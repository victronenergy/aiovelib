#!/usr/bin/env python3

import argparse
import asyncio
import contextlib
import logging
import signal
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from dbus_fast.aio import MessageBus
from dbus_fast.constants import BusType

from aiovelib.service import IntegerItem, Service, TextItem
from aiovelib.inout import (
    GenericInput,
    GenericInputSettings,
    GenericInputType,
    GenericInputTypeMask,
    ReservedLabel,
    SwitchableOutput,
    SwitchableOutputSettings,
    SwitchableOutputType,
    SwitchableOutputTypeMask,
    UIVisibility,
)


SERVICE_NAME = "com.victronenergy.switch.inout_example"
PROCESS_VERSION = "0.1"
GROUP_NAME = "Input/Output Example"
DISCRETE_INPUT_INTERVAL = 1
logger = logging.getLogger("inout-example")


def add_service_info(service):
    service.add_item(TextItem("/ProductName", "Input/Output Example"))
    service.add_item(TextItem("/Mgmt/Connection", "D-Bus example"))
    service.add_item(TextItem("/Mgmt/ProcessName", Path(__file__).name))
    service.add_item(TextItem("/Mgmt/ProcessVersion", PROCESS_VERSION))
    service.add_item(IntegerItem("/Connected", 1))
    service.add_item(IntegerItem("/DeviceInstance", 999))
    service.add_item(IntegerItem("/ProductId", 0xFFFF))
    service.add_item(IntegerItem("/State", 256))


async def log_dbus_change(channel, name, value):
    logger.info(
        "D-Bus write %s/%s: %s -> %s",
        channel.path,
        name,
        channel.format_value(name),
        channel.format_value(name, value),
    )
    return True


def make_output(output_type, name, *, settings=None, **paths):
    return SwitchableOutput(
        str(output_type.value),
        name,
        SwitchableOutputSettings(
            output_type=output_type,
            valid_types=SwitchableOutputTypeMask(1 << output_type),
            group=GROUP_NAME,
            show_ui_control=UIVisibility.ALL,
            **(settings or {}),
        ),
        on_change=log_dbus_change,
        **paths,
    )


def create_outputs():
    return [
        make_output(SwitchableOutputType.MOMENTARY, "Momentary", state=0),
        make_output(SwitchableOutputType.TOGGLE, "Toggle", state=0),
        make_output(
            SwitchableOutputType.DIMMABLE,
            "Dimmable",
            state=0,
            dimming=50,
            settings={"dimming_min": 0, "dimming_max": 100, "step_size": 1},
        ),
        make_output(
            SwitchableOutputType.TEMPERATURE_SETPOINT,
            "Temperature setpoint",
            dimming=20,
            measurement=18.5,
            settings={"dimming_min": 5, "dimming_max": 30, "step_size": 0.5},
        ),
        make_output(
            SwitchableOutputType.STEPPED_SWITCH,
            "Stepped switch",
            state=1,
            dimming=1,
            settings={"dimming_max": 3},
        ),
        make_output(SwitchableOutputType.SLAVE_MODE, "Slave mode", state=0),
        make_output(
            SwitchableOutputType.DROPDOWN,
            "Dropdown",
            dimming=0,
            settings={"dimming_min": 0, "dimming_max": 2, "labels": ["Off", "Eco", "On"]},
        ),
        make_output(
            SwitchableOutputType.BASIC_SLIDER,
            "Basic slider",
            dimming=50,
            settings={"dimming_min": 0, "dimming_max": 100, "step_size": 5, "unit": "%"},
        ),
        make_output(
            SwitchableOutputType.NUMERIC_INPUT,
            "Numeric input",
            dimming=12.5,
            settings={"dimming_min": 0, "dimming_max": 50, "step_size": 0.5, "unit": "A"},
        ),
        make_output(
            SwitchableOutputType.THREE_STATE_SWITCH,
            "Three-state switch",
            state=0,
            auto=0,
        ),
        make_output(
            SwitchableOutputType.BILGE_PUMP_CONTROL,
            "Bilge pump",
            state=0,
            auto=0,
        ),
        make_output(
            SwitchableOutputType.RGB,
            "RGB light",
            state=0,
            light_controls=[0, 100, 100, 0, 0],
        ),
        make_output(
            SwitchableOutputType.CCT,
            "CCT light",
            state=0,
            light_controls=[0, 0, 100, 0, 2700],
        ),
        make_output(
            SwitchableOutputType.RGBW,
            "RGBW light",
            state=0,
            light_controls=[0, 100, 100, 50, 0],
        ),
    ]


def make_input(input_type, name, value, *, value_type=None, settings=None):
    kwargs = {} if value_type is None else {"value_type": value_type}
    return GenericInput(
        str(input_type.value),
        name,
        GenericInputSettings(
            input_type=input_type,
            valid_types=GenericInputTypeMask(1 << input_type),
            group=GROUP_NAME,
            show_ui_input=UIVisibility.ALL,
            **(settings or {}),
        ),
        value=value,
        on_change=log_dbus_change,
        **kwargs,
    )


def create_inputs():
    return [
        make_input(
            GenericInputType.DISCRETE,
            "Discrete input",
            0,
            value_type=IntegerItem,
            settings={
                "labels": list(ReservedLabel), # All labels
                "primary_label": "Contact",
            },
        ),
        make_input(
            GenericInputType.VALUE,
            "Value without range",
            12.4,
            settings={"unit": "V", "primary_label": "Voltage"},
        ),
        make_input(
            GenericInputType.VALUE_WITH_RANGE,
            "Value with range",
            65.0,
            settings={"range_min": 0, "range_max": 100, "decimals": 1, "unit": "%"},
        ),
        make_input(
            GenericInputType.TEMPERATURE,
            "Temperature input",
            21.5,
            settings={"range_min": -40, "range_max": 125, "decimals": 1},
        ),
    ]


async def cycle_discrete_input(input_, stop):
    """Step the discrete input through every label until the service stops."""
    value = input_["Value"]
    while not stop.is_set():
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(stop.wait(), DISCRETE_INPUT_INTERVAL)
        if stop.is_set():
            return
        value = (value + 1) % len(ReservedLabel)
        input_.update("Value", value)
        logger.info("%s/Value: %s", input_.path, input_.format_value("Value"))


async def main(bus_type: BusType) -> None:
    bus = await MessageBus(bus_type=bus_type).connect()
    service = Service(bus, SERVICE_NAME)
    add_service_info(service)
    inputs = create_inputs()
    inouts = [*create_outputs(), *inputs]
    registered = []

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for signum in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(signum, stop.set)

    try:
        for inout in inouts:
            inout.register(service)
            registered.append(inout)
            logger.info("Exported %s", inout.path)
        await service.register()

        logger.info("Running %s", SERVICE_NAME)
        logger.info("Press Ctrl+C to stop")
        cycler = asyncio.create_task(cycle_discrete_input(inputs[0], stop))
        try:
            await stop.wait()
        finally:
            cycler.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await cycler
    finally:
        for inout in reversed(registered):
            inout.deregister()
        await service.close()
        bus.disconnect()
        await bus.wait_for_disconnect()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--dbus",
        choices=("session", "system"),
        default="system",
        help="D-Bus connection to use (default: system)",
    )
    args = parser.parse_args()
    asyncio.run(main(BusType.SESSION if args.dbus == "session" else BusType.SYSTEM))