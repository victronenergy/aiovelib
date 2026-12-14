""" Tests for the S2-over-D-Bus resource manager in aiovelib.s2.

	A scripted CEM drives the real S2ResourceManagerItem through its D-Bus
	entry points (_on_connect/_on_message/_on_disconnect), with the outgoing
	Message signal captured in-process. This exercises the full stack:
	D-Bus item -> DbusMediumConnection -> s2python S2AsyncConnection ->
	DynamicResourceManagerHandler -> control types. No session bus needed. """

import gc
import json
import uuid
import weakref
import asyncio
from datetime import datetime, timezone

import pytest

from s2python.common import (
	Commodity,
	CommodityQuantity,
	ControlType as ProtocolControlType,
	Currency,
	Duration,
	EnergyManagementRole,
	Handshake,
	HandshakeResponse,
	PowerMeasurement,
	PowerValue,
	ReceptionStatus,
	ReceptionStatusValues,
	Role,
	RoleType,
	SelectControlType,
)
from s2python.ombc import OMBCInstruction
from s2python.version import S2_VERSION

from aiovelib.s2 import (
	AssetDetails,
	NoControlControlType,
	OMBCControlType,
	S2ConnEventType,
	S2ResourceManagerItem,
)
from aiovelib.test.service import MockService

CLIENT_ID = "test-cem"


def dbus_call(item, name, *args):
	""" Call a @method-decorated D-Bus handler directly. The dbus_fast/dbus_next
		method decorator discards the return value on direct calls, so unwrap. """
	return getattr(item, name).__wrapped__(item, *args)


class RecordingOmbc(OMBCControlType):
	def __init__(self):
		self.activated = 0
		self.deactivated = 0
		self.instructions = []

	async def handle_instruction(self, connection, msg, send_okay):
		self.instructions.append(msg)
		await send_okay()

	async def activate(self, connection):
		self.activated += 1

	async def deactivate(self, connection):
		self.deactivated += 1


class RecordingNoControl(NoControlControlType):
	def __init__(self):
		self.activated = 0
		self.deactivated = 0

	async def activate(self, connection):
		self.activated += 1

	async def deactivate(self, connection):
		self.deactivated += 1


class SlowNoControl(NoControlControlType):
	def __init__(self):
		self.calls = []

	async def activate(self, connection):
		self.calls.append("activate")

	async def deactivate(self, connection):
		# Takes a while, as a real deactivation: the new session must wait for it
		await asyncio.sleep(0.01)
		self.calls.append("deactivate")


def make_asset_details():
	return AssetDetails(
		resource_id=uuid.uuid4(),
		name="Test EVCS",
		manufacturer="Victron Energy",
		model="Test",
		firmware_version="1.0",
		serial_number="HQ00000000",
		instruction_processing_delay=Duration.from_milliseconds(250),
		roles=[Role(role=RoleType.ENERGY_CONSUMER, commodity=Commodity.ELECTRICITY)],
		currency=Currency.EUR,
		provides_forecast=False,
		provides_power_measurements=[CommodityQuantity.ELECTRIC_POWER_L1],
	)


class CemSimulator:
	""" Drives an S2ResourceManagerItem like a CEM would over D-Bus. """

	def __init__(self, item, client_id=CLIENT_ID):
		self.item = item
		self.client_id = client_id
		self.outbox = asyncio.Queue()
		self.disconnect_signals = []
		# Shadow the D-Bus signals with in-process captures
		item._send_message = self._capture_message
		item._send_disconnect = self._capture_disconnect

	def _capture_message(self, message):
		self.outbox.put_nowait(json.loads(message))
		return [self.item.client_id, message]

	def _capture_disconnect(self, reason, client_id=None):
		self.disconnect_signals.append((client_id, reason))
		return [client_id, reason]

	async def connect(self, keep_alive_interval=60):
		return await dbus_call(self.item, "_on_connect",
			self.client_id, keep_alive_interval)

	async def disconnect(self):
		await dbus_call(self.item, "_on_disconnect", self.client_id)

	async def send(self, s2_msg):
		await dbus_call(self.item, "_on_message", self.client_id, s2_msg.to_json())

	async def send_raw(self, raw):
		await dbus_call(self.item, "_on_message", self.client_id, raw)

	async def expect(self, message_type, timeout=2.0):
		""" Return the next RM message, asserting its type. """
		msg = await asyncio.wait_for(self.outbox.get(), timeout)
		assert msg["message_type"] == message_type, \
			f"expected {message_type}, got {msg}"
		return msg

	async def ack(self, msg, status=ReceptionStatusValues.OK):
		await self.send(ReceptionStatus(
			subject_message_id=uuid.UUID(msg["message_id"]),
			status=status,
			diagnostic_label="test ack",
		))

	async def do_handshake(self):
		""" Complete the S2 handshake and ResourceManagerDetails exchange. """
		handshake = await self.expect("Handshake")
		await self.ack(handshake)
		await self.send(Handshake(
			message_id=uuid.uuid4(),
			role=EnergyManagementRole.CEM,
			supported_protocol_versions=[S2_VERSION],
		))
		await self.expect("ReceptionStatus")
		await self.send(HandshakeResponse(
			message_id=uuid.uuid4(),
			selected_protocol_version=S2_VERSION,
		))
		await self.expect("ReceptionStatus")
		rm_details = await self.expect("ResourceManagerDetails")
		await self.ack(rm_details)
		return rm_details

	async def select_control_type(self, control_type):
		await self.send(SelectControlType(
			message_id=uuid.uuid4(),
			control_type=control_type,
		))
		await self.expect("ReceptionStatus")


async def make_rm_item(ready=True, control_types=None, asset_details=None):
	service = MockService("com.victronenergy.evcharger.test")
	item = S2ResourceManagerItem("/S2/0/Rm")
	service.add_item(item)
	if ready:
		await item.set_ready(
			True,
			control_types=control_types,
			asset_details=asset_details or make_asset_details(),
		)
	return item


def make_ombc_instruction(operation_mode_id=None):
	return OMBCInstruction(
		message_id=uuid.uuid4(),
		id=uuid.uuid4(),
		execution_time=datetime.now(timezone.utc),
		operation_mode_id=operation_mode_id or uuid.uuid4(),
		operation_mode_factor=0.5,
		abnormal_condition=False,
	)


def make_power_measurement(value=0.0):
	return PowerMeasurement(
		message_id=uuid.uuid4(),
		measurement_timestamp=datetime.now(timezone.utc),
		values=[PowerValue(
			commodity_quantity=CommodityQuantity.ELECTRIC_POWER_L1,
			value=value,
		)],
	)


async def test_discover_and_ready_state():
	item = await make_rm_item(ready=False)
	assert await dbus_call(item, "_on_discover") is False
	assert await dbus_call(item, "_on_connect", CLIENT_ID, 60) is False

	await item.set_ready(True, control_types=[RecordingNoControl()],
		asset_details=make_asset_details())
	assert await dbus_call(item, "_on_discover") is True
	assert item.value == "Ready"
	await item.close()


async def test_full_lifecycle_with_ombc():
	ombc = RecordingOmbc()
	no_control = RecordingNoControl()
	item = await make_rm_item(control_types=[no_control, ombc])
	cem = CemSimulator(item)
	try:
		assert await cem.connect() is True
		connected = await item.wait_connected()
		assert connected.client_id == CLIENT_ID
		assert item.is_connected

		rm_details = await cem.do_handshake()
		assert rm_details["available_control_types"] == [
			"NOT_CONTROLABLE", "OPERATION_MODE_BASED_CONTROL"]

		await cem.select_control_type(
			ProtocolControlType.OPERATION_MODE_BASED_CONTROL)
		assert ombc.activated == 1

		instruction = make_ombc_instruction()
		await cem.send(instruction)
		status = await cem.expect("ReceptionStatus")
		assert status["status"] == "OK"
		assert len(ombc.instructions) == 1
		assert ombc.instructions[0].id == instruction.id

		await cem.disconnect()
		ev = await asyncio.wait_for(item.wait_disconnected(), 2)
		assert ev.client_id == CLIENT_ID
		await asyncio.wait_for(item._main_task, 2)
		assert ombc.deactivated == 1  # via ConnectionStopped
		assert not item.is_connected
		assert item.value == "Ready"
	finally:
		await item.close()


async def test_rm_sends_messages_and_awaits_reception_status():
	item = await make_rm_item(control_types=[RecordingNoControl()])
	cem = CemSimulator(item)
	try:
		await cem.connect()
		await cem.do_handshake()

		send_task = asyncio.ensure_future(
			item.send_msg_and_await_reception_status(
				make_power_measurement(1380.0)))
		sent = await cem.expect("PowerMeasurement")
		await cem.ack(sent)
		reception_status = await asyncio.wait_for(send_task, 2)
		assert reception_status.status == ReceptionStatusValues.OK
	finally:
		await item.close()


async def send_and_forget(item, cem):
	await item.send_msg_and_forget(make_power_measurement())
	await cem.ack(await cem.expect("PowerMeasurement"))


async def send_and_await(item, cem):
	send_task = asyncio.ensure_future(
		item.send_msg_and_await_reception_status(make_power_measurement()))
	await cem.ack(await cem.expect("PowerMeasurement"))
	await send_task


async def send_resource_manager_details(item, cem):
	send_task = asyncio.ensure_future(item.send_resource_manager_details())
	await cem.ack(await cem.expect("ResourceManagerDetails"))
	await send_task


async def acknowledge_twice(item, cem):
	await item.send_msg_and_forget(make_power_measurement())
	power_measurement = await cem.expect("PowerMeasurement")
	await cem.ack(power_measurement)
	await cem.ack(power_measurement)


async def acknowledge_unknown_message(item, cem):
	await cem.send(ReceptionStatus(
		subject_message_id=uuid.uuid4(),
		status=ReceptionStatusValues.OK,
	))


@pytest.mark.parametrize("exchange", [
	send_and_forget, send_and_await, send_resource_manager_details,
	acknowledge_twice, acknowledge_unknown_message])
async def test_reception_statuses_leave_nothing_behind(exchange):
	""" The CEM acknowledges every message, and may send statuses that
		nobody waits for. Whatever the RM keeps per status grows for as
		long as the CEM stays connected: months. """
	item = await make_rm_item(control_types=[RecordingNoControl()])
	cem = CemSimulator(item)
	try:
		await cem.connect()
		await cem.do_handshake()
		await asyncio.sleep(0.1)
		tasks = len(asyncio.all_tasks())

		for _ in range(10):
			await exchange(item, cem)
		await asyncio.sleep(0.1)

		assert len(asyncio.all_tasks()) == tasks
		awaiter = item.connection._reception_status_awaiter
		assert not any(vars(awaiter).values())
	finally:
		await item.close()


async def test_disconnected_connection_is_freed():
	""" The CEM reconnects after each restart of its own and each missed
		KeepAlive, while the RM keeps running. """
	item = await make_rm_item(control_types=[RecordingNoControl()])
	cem = CemSimulator(item)
	try:
		await cem.connect()
		await cem.do_handshake()
		for _ in range(10):
			await send_and_forget(item, cem)
		connection = weakref.ref(item.connection)
		await cem.disconnect()
		await asyncio.wait_for(item._main_task, 2)

		gc.collect()
		assert connection() is None
	finally:
		await item.close()


async def test_dynamic_resource_manager_details_update():
	ombc = RecordingOmbc()
	no_control = RecordingNoControl()
	item = await make_rm_item(control_types=[no_control, ombc])
	cem = CemSimulator(item)
	try:
		await cem.connect()
		await cem.do_handshake()

		# Shrink the offered control types at runtime (as evcs_s2 does)
		send_task = asyncio.ensure_future(
			item.send_resource_manager_details(control_types=[no_control]))
		rm_details = await cem.expect("ResourceManagerDetails")
		assert rm_details["available_control_types"] == ["NOT_CONTROLABLE"]
		await cem.ack(rm_details)
		await asyncio.wait_for(send_task, 2)

		# The CEM can only select what is currently offered
		await cem.select_control_type(ProtocolControlType.NOT_CONTROLABLE)
		assert no_control.activated == 1
		assert ombc.activated == 0
	finally:
		await item.close()


async def test_reception_status_timeout_tears_down_connection():
	item = await make_rm_item(control_types=[RecordingNoControl()])
	cem = CemSimulator(item)
	try:
		await cem.connect()
		await cem.do_handshake()

		with pytest.raises((TimeoutError, asyncio.TimeoutError)):
			await item.send_msg_and_await_reception_status(
				make_power_measurement(), timeout_reception_status=0.05)

		# The failed exchange must tear the connection down (as before)
		ev = await asyncio.wait_for(item.wait_disconnected(), 2)
		assert ev.client_id == CLIENT_ID
		assert not item.is_connected
		assert item.value == "Ready"
	finally:
		await item.close()


async def test_restart_connection_event_tears_down_connection():
	item = await make_rm_item(control_types=[RecordingNoControl()])
	cem = CemSimulator(item)
	try:
		await cem.connect()
		await cem.do_handshake()

		item._restart_connection_event.set()

		ev = await asyncio.wait_for(item.wait_disconnected(), 2)
		assert ev.client_id == CLIENT_ID
		assert not item.is_connected
		assert item.value == "Ready"
	finally:
		await item.close()


async def test_reconnect_starts_a_new_session():
	""" A CEM that restarted connects again without a Disconnect. """
	control_type = SlowNoControl()
	item = await make_rm_item(control_types=[control_type])
	cem = CemSimulator(item)
	try:
		for keep_alive_interval in (60, 30):
			assert await cem.connect(keep_alive_interval) is True
			await cem.do_handshake()
			await cem.select_control_type(ProtocolControlType.NOT_CONTROLABLE)

		assert control_type.calls == ["activate", "deactivate", "activate"]
		assert item.keep_alive_interval == 30
		events = []
		while not item._conn_events.empty():
			events.append(item._conn_events.get_nowait().type)
		assert events == [S2ConnEventType.READY, S2ConnEventType.CONNECTED]
	finally:
		await item.close()


async def connect_other_client(item, cem):
	await dbus_call(item, "_on_connect", "other-cem", 60)


async def disconnect(item, cem):
	await cem.disconnect()


async def disconnect_and_connect(item, cem):
	await cem.disconnect()
	await cem.connect()


async def set_not_ready(item, cem):
	await item.set_ready(False)


async def connect_again(item, cem):
	await cem.connect()


@pytest.mark.parametrize("call, client_id, ready", [
	(connect_other_client, CLIENT_ID, True),
	(disconnect, None, True),
	(disconnect_and_connect, CLIENT_ID, True),
	(set_not_ready, None, False),
	(connect_again, CLIENT_ID, True)])
async def test_calls_during_a_reconnect(call, client_id, ready):
	""" What arrives while the old session deactivates its control type. """
	item = await make_rm_item(control_types=[SlowNoControl()])
	cem = CemSimulator(item)
	try:
		await cem.connect()
		await cem.do_handshake()
		await cem.select_control_type(ProtocolControlType.NOT_CONTROLABLE)

		await asyncio.gather(cem.connect(), call(item, cem))

		assert (item.client_id, item.is_ready) == (client_id, ready)
		sessions = [t for t in asyncio.all_tasks()
			if t.get_coro().__name__ == "_run_connection"]
		assert len(sessions) == (client_id is not None)
	finally:
		await item.close()


async def test_second_client_rejected_while_connected():
	item = await make_rm_item(control_types=[RecordingNoControl()])
	cem = CemSimulator(item)
	try:
		await cem.connect()
		assert await dbus_call(item, "_on_connect", "other-cem", 60) is False
	finally:
		await item.close()


async def test_reconnect_after_disconnect_has_fresh_state():
	ombc = RecordingOmbc()
	item = await make_rm_item(control_types=[ombc])
	cem = CemSimulator(item)
	try:
		await cem.connect()
		first_handshake = await cem.do_handshake()
		first_connection = item.connection
		await cem.disconnect()
		await asyncio.wait_for(item._main_task, 2)

		# Reconnect: a fresh S2AsyncConnection must be used and the full
		# handshake must work again, undisturbed by the previous session.
		assert await cem.connect() is True
		assert item.connection is not first_connection
		second_handshake = await cem.do_handshake()
		assert second_handshake["message_id"] != first_handshake["message_id"]

		# A stale ReceptionStatus for a first-session message id must not
		# break the new session (fresh ReceptionStatusAwaiter).
		await cem.send(ReceptionStatus(
			subject_message_id=uuid.UUID(first_handshake["message_id"]),
			status=ReceptionStatusValues.OK,
			diagnostic_label="stale",
		))
		await cem.select_control_type(
			ProtocolControlType.OPERATION_MODE_BASED_CONTROL)
		assert ombc.activated == 1
	finally:
		await item.close()


async def test_invalid_json_is_answered_with_invalid_data():
	item = await make_rm_item(control_types=[RecordingNoControl()])
	cem = CemSimulator(item)
	try:
		await cem.connect()
		await cem.do_handshake()

		await cem.send_raw("this is not json")
		status = await cem.expect("ReceptionStatus")
		assert status["status"] == "INVALID_DATA"
		assert item.is_connected  # protocol error must not kill the link
	finally:
		await item.close()


async def test_keep_alive_miss_disconnects():
	item = await make_rm_item(control_types=[RecordingNoControl()])
	cem = CemSimulator(item)
	try:
		await cem.connect(keep_alive_interval=1)
		await item.wait_connected()
		item.last_seen -= 10  # simulate a long-gone client

		ev = await asyncio.wait_for(item.wait_disconnected(), 5)
		assert ev.reason == "KeepAlive missed"
		assert cem.disconnect_signals  # CEM was notified
		assert not item.is_connected
	finally:
		await item.close()


async def test_send_without_connection_raises():
	item = await make_rm_item(control_types=[RecordingNoControl()])
	try:
		with pytest.raises(RuntimeError):
			await item.send_msg_and_forget(make_ombc_instruction())
	finally:
		await item.close()


async def test_close_while_connected_unwinds():
	item = await make_rm_item(control_types=[RecordingNoControl()])
	cem = CemSimulator(item)
	await cem.connect()
	await cem.do_handshake()

	await asyncio.wait_for(item.close(), 5)
	assert not item.is_connected
	assert not item.is_ready
	assert item._main_task is None
