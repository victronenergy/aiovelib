from __future__ import annotations

import inspect
import logging
import re
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Iterable, Protocol

from aiovelib.enums import SafeIntEnum, SafeIntFlag, SafeStrEnum
from aiovelib.localsettings import Setting, SettingsService
from aiovelib.service import (
    DoubleItem,
    IntegerArrayItem,
    IntegerItem,
    Item,
    TextArrayItem,
    TextItem,
)

logger = logging.getLogger(__name__)


class _Unset:
    pass


UNSET = _Unset()
OptionalValue = Any | _Unset
ChangeHandler = Callable[["InOut", str, Any], bool | None | Awaitable[bool | None]]
Validator = Callable[[Any], bool]


class SwitchableOutputType(SafeIntEnum):
    MOMENTARY = 0
    TOGGLE = 1
    DIMMABLE = 2
    TEMPERATURE_SETPOINT = 3
    STEPPED_SWITCH = 4
    SLAVE_MODE = 5
    DROPDOWN = 6
    BASIC_SLIDER = 7
    NUMERIC_INPUT = 8
    THREE_STATE_SWITCH = 9
    BILGE_PUMP_CONTROL = 10
    RGB = 11
    CCT = 12
    RGBW = 13


class SwitchableOutputTypeMask(SafeIntFlag):
    NONE = 0
    MOMENTARY = 1 << SwitchableOutputType.MOMENTARY
    TOGGLE = 1 << SwitchableOutputType.TOGGLE
    DIMMABLE = 1 << SwitchableOutputType.DIMMABLE
    TEMPERATURE_SETPOINT = 1 << SwitchableOutputType.TEMPERATURE_SETPOINT
    STEPPED_SWITCH = 1 << SwitchableOutputType.STEPPED_SWITCH
    SLAVE_MODE = 1 << SwitchableOutputType.SLAVE_MODE
    DROPDOWN = 1 << SwitchableOutputType.DROPDOWN
    BASIC_SLIDER = 1 << SwitchableOutputType.BASIC_SLIDER
    NUMERIC_INPUT = 1 << SwitchableOutputType.NUMERIC_INPUT
    THREE_STATE_SWITCH = 1 << SwitchableOutputType.THREE_STATE_SWITCH
    BILGE_PUMP_CONTROL = 1 << SwitchableOutputType.BILGE_PUMP_CONTROL
    RGB = 1 << SwitchableOutputType.RGB
    CCT = 1 << SwitchableOutputType.CCT
    RGBW = 1 << SwitchableOutputType.RGBW


class SwitchFunction(SafeIntEnum):
    ALARM = 0
    GENERATOR_START_STOP = 1
    MANUAL = 2
    TANK_PUMP = 3
    TEMPERATURE = 4
    GENSET_HELPER_RELAY = 5
    OPPORTUNITY_LOAD = 6


class SwitchFunctionMask(SafeIntFlag):
    NONE = 0
    ALARM = 1 << SwitchFunction.ALARM
    GENERATOR_START_STOP = 1 << SwitchFunction.GENERATOR_START_STOP
    MANUAL = 1 << SwitchFunction.MANUAL
    TANK_PUMP = 1 << SwitchFunction.TANK_PUMP
    TEMPERATURE = 1 << SwitchFunction.TEMPERATURE
    GENSET_HELPER_RELAY = 1 << SwitchFunction.GENSET_HELPER_RELAY
    OPPORTUNITY_LOAD = 1 << SwitchFunction.OPPORTUNITY_LOAD


class UIVisibility(SafeIntFlag):
    HIDDEN = 0
    ALL = 0b0001
    LOCAL = 0b0010
    REMOTE = 0b0100
    WATCH = 0b1000


class InOutCapabilities(SafeIntFlag):
    """API-wide capabilities shared by switchable outputs and generic inputs."""

    NONE = 0
    WATCH_UI_VISIBILITY = 0b1


class SwitchableOutputStatus(SafeIntFlag):
    OFF = 0x00
    POWERED = 0x01
    TRIPPED = 0x02
    OVER_TEMPERATURE = 0x04
    OUTPUT_FAULT = 0x08
    ON = POWERED | OUTPUT_FAULT
    SHORT_FAULT = 0x10
    DISABLED = 0x20
    BYPASSED = 0x40
    EXTERNAL_CONTROL = 0x80


class Polarity(SafeIntEnum):
    ACTIVE_HIGH = 0
    ACTIVE_LOW = 1


class StartupState(SafeIntEnum):
    OFF = 0
    ON = 1
    RESTORE_FROM_MEMORY = 2


class DimCurve(SafeIntEnum):
    LINEAR = 0
    OPTICAL = 1


class FuseDetection(SafeIntEnum):
    DISABLED = 0
    ENABLED = 1
    WHEN_OUTPUT_IS_OFF = 2


class GenericInputType(SafeIntEnum):
    DISCRETE = 0
    VALUE = 1
    VALUE_WITH_RANGE = 2
    TEMPERATURE = 3


class GenericInputTypeMask(SafeIntFlag):
    NONE = 0
    DISCRETE = 1 << GenericInputType.DISCRETE
    VALUE = 1 << GenericInputType.VALUE
    VALUE_WITH_RANGE = 1 << GenericInputType.VALUE_WITH_RANGE
    TEMPERATURE = 1 << GenericInputType.TEMPERATURE


class GenericInputEvent(SafeIntFlag):
    NONE = 0
    TOGGLE = 0x01
    SINGLE_TAP = 0x02
    DOUBLE_TAP = 0x04
    SWIPE_UP = 0x08


class GenericInputStatus(SafeIntFlag):
    OK = 0x00
    FAULT = 0x01
    BATTERY_LOW = 0x02


class DigitalInputMode(SafeIntEnum):
    DISABLED = 0
    DIGITAL_INPUT = 1
    ON_OFF_SWITCH = 2
    TOGGLE_SWITCH = 3
    PUSH_BUTTON_ON_OFF = 4
    PUSH_BUTTON_DIMMER = 5


class BinarySetting(SafeIntEnum):
    DISABLED = 0
    ENABLED = 1


class Storage(SafeIntEnum):
    """Where a user-configurable setting survives a restart."""

    NONE = 0
    LOCAL = 1
    DEVICE = 2


class ChannelDirection(SafeIntEnum):
    UNDEFINED = -1
    OUTPUT = 0
    INPUT = 1


class ReservedUnit(SafeStrEnum):
    SPEED = "/Speed"
    TEMPERATURE = "/Temperature"
    VOLUME = "/Volume"


class ReservedLabel(SafeStrEnum):
    LOW = "/low"
    HIGH = "/high"
    OFF = "/off"
    ON = "/on"
    OPEN = "/open"
    CLOSED = "/closed"
    OK = "/ok"
    ALARM = "/alarm"
    STOPPED = "/stopped"
    RUNNING = "/running"
    RELEASED = "/released"
    PRESSED = "/pressed"
    HOLDING = "/holding"


def _optional_enum(value: OptionalValue, enum_type: type[SafeIntEnum]) -> OptionalValue:
    if value is UNSET or value is None:
        return value
    return enum_type(value)


def _optional_flag(value: OptionalValue, flag_type: type[SafeIntFlag]) -> OptionalValue:
    if value is UNSET or value is None:
        return value
    return flag_type(value)


def _optional_text(value: OptionalValue) -> OptionalValue:
    if value is UNSET or value is None:
        return value
    return str(value)


def _optional_text_list(value: OptionalValue) -> OptionalValue:
    if value is UNSET or value is None:
        return value
    return [str(entry) for entry in value]


def _in_flag_range(value: Any, flag_type: type[SafeIntFlag]) -> bool:
    """Accept only values covered by the bits the flag type defines."""
    mask = 0
    for member in flag_type:
        mask |= int(member)
    return 0 <= value <= mask


class ItemService(Protocol):
    objects: dict[str, Item]

    def add_item(self, item: Item) -> None: ...

    def remove_item(self, path: str) -> None: ...


class SettingsStore(Protocol):
    """Non-volatile storage for the settings a channel declares as Storage.LOCAL."""

    async def load(self, inout: "InOut", names: tuple[str, ...]) -> dict[str, Any]: ...

    async def save(self, inout: "InOut", name: str, value: Any) -> bool: ...


CAPABILITIES_PATH = "/SwitchableOutput/Capabilities"
SUPPORTED_CAPABILITIES = InOutCapabilities.WATCH_UI_VISIBILITY


def add_capabilities(service: ItemService) -> Item:
    """Publish the API-wide capabilities path shared by outputs and inputs."""
    existing = service.objects.get(CAPABILITIES_PATH)
    if existing is not None:
        return existing
    item = IntegerItem(CAPABILITIES_PATH, SUPPORTED_CAPABILITIES)
    service.add_item(item)
    return item


@dataclass
class SwitchableOutputSettings:
    output_type: SwitchableOutputType
    valid_types: SwitchableOutputTypeMask
    group: str | None = None
    custom_name: str | None = None
    show_ui_control: UIVisibility | None | _Unset = UNSET
    adjustable: BinarySetting | None | _Unset = UNSET
    function: SwitchFunction | None | _Unset = UNSET
    valid_functions: SwitchFunctionMask | None | _Unset = UNSET
    fuse_rating: OptionalValue = UNSET
    dimming_min: OptionalValue = UNSET
    dimming_max: OptionalValue = UNSET
    step_size: OptionalValue = UNSET
    decimals: OptionalValue = UNSET
    unit: str | ReservedUnit | None | _Unset = UNSET
    polarity: Polarity | None | _Unset = UNSET
    startup_state: StartupState | None | _Unset = UNSET
    startup_dimming: OptionalValue = UNSET
    dim_curve: DimCurve | None | _Unset = UNSET
    output_limit_min: OptionalValue = UNSET
    output_limit_max: OptionalValue = UNSET
    fuse_detection: FuseDetection | None | _Unset = UNSET
    labels: list[str | ReservedLabel] | None | _Unset = UNSET

    def __post_init__(self) -> None:
        self.output_type = SwitchableOutputType(self.output_type)
        self.valid_types = SwitchableOutputTypeMask(self.valid_types)
        self.show_ui_control = _optional_flag(self.show_ui_control, UIVisibility)
        self.adjustable = _optional_enum(self.adjustable, BinarySetting)
        self.function = _optional_enum(self.function, SwitchFunction)
        self.valid_functions = _optional_flag(self.valid_functions, SwitchFunctionMask)
        self.polarity = _optional_enum(self.polarity, Polarity)
        self.startup_state = _optional_enum(self.startup_state, StartupState)
        self.dim_curve = _optional_enum(self.dim_curve, DimCurve)
        self.fuse_detection = _optional_enum(self.fuse_detection, FuseDetection)
        self.unit = _optional_text(self.unit)
        self.labels = _optional_text_list(self.labels)

        if not self.supports_type(self.output_type):
            raise ValueError("output_type must be included in valid_types")
        if (
            self.function is not UNSET
            and self.function is not None
            and self.valid_functions is not UNSET
            and self.valid_functions is not None
            and not self.supports_function(self.function)
        ):
            raise ValueError("function must be included in valid_functions")

    def supports_type(self, output_type: SwitchableOutputType | int) -> bool:
        output_type = SwitchableOutputType(output_type)
        return bool(self.valid_types & (1 << output_type))

    def supports_function(self, function: SwitchFunction | int) -> bool:
        if self.valid_functions is UNSET or self.valid_functions is None:
            return False
        function = SwitchFunction(function)
        return bool(self.valid_functions & (1 << function))

    @property
    def settings_writeable(self) -> bool:
        return self.adjustable != BinarySetting.DISABLED

    @property
    def type_configurable(self) -> bool:
        """A single valid type leaves the user nothing to choose."""
        return int(self.valid_types).bit_count() > 1

    @property
    def function_configurable(self) -> bool:
        if self.valid_functions is UNSET or self.valid_functions is None:
            return False
        return int(self.valid_functions).bit_count() > 1


@dataclass
class GenericInputSettings:
    input_type: GenericInputType
    valid_types: GenericInputTypeMask
    group: str | None = None
    custom_name: str | None = None
    show_ui_input: UIVisibility | None | _Unset = UNSET
    unit: str | ReservedUnit | None | _Unset = UNSET
    labels: list[str | ReservedLabel] | None | _Unset = UNSET
    primary_label: OptionalValue = UNSET
    range_max: OptionalValue = UNSET
    range_min: OptionalValue = UNSET
    decimals: OptionalValue = UNSET
    invert: BinarySetting | None | _Unset = UNSET
    digital_input_mode: DigitalInputMode | None | _Unset = UNSET

    def __post_init__(self) -> None:
        self.input_type = GenericInputType(self.input_type)
        self.valid_types = GenericInputTypeMask(self.valid_types)
        self.show_ui_input = _optional_flag(self.show_ui_input, UIVisibility)
        self.invert = _optional_enum(self.invert, BinarySetting)
        self.digital_input_mode = _optional_enum(self.digital_input_mode, DigitalInputMode)
        self.unit = _optional_text(self.unit)
        self.labels = _optional_text_list(self.labels)

        if not self.supports_type(self.input_type):
            raise ValueError("input_type must be included in valid_types")

    def supports_type(self, input_type: GenericInputType | int) -> bool:
        input_type = GenericInputType(input_type)
        return bool(self.valid_types & (1 << input_type))

    @property
    def type_configurable(self) -> bool:
        """A single valid type leaves the user nothing to choose."""
        return int(self.valid_types).bit_count() > 1


class InOut:
    """A dynamically attachable collection of D-Bus items for one channel."""

    def __init__(
        self,
        channel: str,
        kind: str,
        on_change: ChangeHandler | None = None,
        device_managed: Iterable[str] | None = None,
    ):
        if not channel or "/" in channel:
            raise ValueError("channel must be a non-empty D-Bus path segment")
        self.channel = channel
        self.path = f"/{kind}/{channel}"
        self.on_change = on_change
        self._device_managed = frozenset(device_managed or ())
        self._items: dict[str, Item] = {}
        self._storage: dict[str, Storage] = {}
        self._validators: dict[str, Validator] = {}
        self._store: SettingsStore | None = None
        self._service: ItemService | None = None

    @property
    def is_registered(self) -> bool:
        return self._service is not None

    @property
    def paths(self) -> tuple[str, ...]:
        return tuple(self._items)

    @property
    def persistence(self) -> dict[str, Storage]:
        """Settings that must outlive a restart, and where each one is kept."""
        return dict(self._storage)

    async def restore(self, store: SettingsStore) -> None:
        """Load stored settings before the channel is exported, so no default is
        ever published to D-Bus."""
        if self.is_registered:
            raise RuntimeError("restore must be called before register")

        self._store = store
        names = tuple(
            name for name, storage in self._storage.items() if storage is Storage.LOCAL
        )
        if not names:
            return

        for name, value in (await store.load(self, names)).items():
            item = self._items[f"{self.path}/{name}"]
            if self._acceptable(name, item, value):
                item._set_local_value(item._coerce_value(value))
            else:
                # Stored under a since-narrowed range; reset it to what the device offers.
                logger.warning(
                    "%s/%s: discarding unusable stored value %r", self.path, name, value
                )
                await store.save(self, name, item.value)

    def _acceptable(self, name: str, item: Item, value: Any) -> bool:
        if value is None:
            return False
        try:
            value = item._coerce_value(value)
        except (ValueError, TypeError):
            return False
        validator = self._validators.get(name)
        return validator is None or bool(validator(value))

    async def _persist(self, name: str, value: Any) -> bool:
        """Storage.DEVICE settings are kept by on_change, so only LOCAL lands here."""
        if self._store is None or self._storage.get(name) is not Storage.LOCAL:
            return True
        try:
            return await self._store.save(self, name, value)
        except Exception:
            logger.exception("%s/%s: failed to store %r", self.path, name, value)
            return False

    def register(self, service: ItemService) -> None:
        if self._service is service:
            return
        if self._service is not None:
            raise RuntimeError("channel is already registered to another service")

        collisions = self._items.keys() & service.objects.keys()
        if collisions:
            raise ValueError(f"D-Bus path already registered: {sorted(collisions)[0]}")

        add_capabilities(service)
        added: list[str] = []
        try:
            for item in self._items.values():
                service.add_item(item)
                added.append(item.path)
        except Exception:
            for path in reversed(added):
                service.remove_item(path)
            raise
        self._service = service

    def deregister(self) -> None:
        if self._service is None:
            return
        service = self._service
        for path in reversed(self.paths):
            service.remove_item(path)
        self._service = None

    def get(self, name: str) -> Any:
        return self._item(name).value

    def label_for(self, value: Any) -> str | None:
        """Return the configured label for an integral value, if available."""
        labels = self._items.get(f"{self.path}/Settings/Labels")
        if labels is None or labels.value is None:
            return None
        if isinstance(value, bool):
            index = int(value)
        elif isinstance(value, int):
            index = value
        elif isinstance(value, float) and value.is_integer():
            index = int(value)
        else:
            return None
        if index < 0 or index >= len(labels.value):
            return None
        return str(labels.value[index])

    def unit_for(self, name: str) -> str | None:
        """Return the configured unit for a numeric value item, if available."""
        if name not in ("Dimming", "Value"):
            return None
        unit = self._items.get(f"{self.path}/Settings/Unit")
        if unit is None or unit.value in (None, ""):
            return None
        return str(unit.value)

    def format_value(self, name: str, value: Any = UNSET) -> str:
        """Format a value with configured precision, label, and unit."""
        if value is UNSET:
            value = self.get(name)

        decimals = self._items.get(f"{self.path}/Settings/Decimals")
        if (
            isinstance(value, (int, float))
            and not isinstance(value, bool)
            and decimals is not None
            and isinstance(decimals.value, int)
            and decimals.value >= 0
        ):
            formatted = f"{value:.{decimals.value}f}"
        else:
            formatted = repr(value)

        label = self.label_for(value) if name in ("Dimming", "Value") else None
        if label is not None:
            formatted += f" ({label})"
        unit = self.unit_for(name)
        if unit is not None:
            formatted += f" {unit}"
        return formatted

    def update(self, name: str, value: Any) -> None:
        """Publish a value received from the device without invoking controls."""
        item = self._item(name)
        if value is None:
            change = item._set_local_value(None)
            if change is not None and item.service is not None:
                item.service.send_items_changed({item.path: change})
            return
        item.set_local_value(value)

    def invalidate(self, name: str) -> None:
        """Keep an optional path exported but publish an invalid D-Bus value."""
        self.update(name, None)

    def control(self, name: str, value: Any) -> bool:
        """Apply a value through the same callback used by a D-Bus write."""
        item = self._item(name)
        if not item.writeable:
            return False
        return item.set_value(value) == 0

    def __getitem__(self, name: str) -> Any:
        return self.get(name)

    def __setitem__(self, name: str, value: Any) -> None:
        self.update(name, value)

    def _item(self, name: str) -> Item:
        path = name if name.startswith("/") else f"{self.path}/{name}"
        try:
            return self._items[path]
        except KeyError:
            raise KeyError(f"unknown or unavailable channel item: {name}") from None

    def _add(
        self,
        name: str,
        item_type: type[Item],
        value: OptionalValue,
        *,
        writeable: bool = False,
        validator: Validator | None = None,
    ) -> None:
        if value is UNSET:
            return
        path = f"{self.path}/{name}"
        self._items[path] = item_type(
            path,
            value,
            writeable=writeable,
            onchange=(
                self._make_onchange(name, validator)
                if writeable and (self.on_change or validator or name in self._storage)
                else None
            ),
        )

    def _add_setting(
        self,
        name: str,
        item_type: type[Item],
        value: OptionalValue,
        *,
        configurable: bool = True,
        validator: Validator | None = None,
    ) -> None:
        """Device description stays read-only; user configuration is persisted."""
        if value is UNSET:
            return
        if not configurable:
            self._add(name, item_type, value)
            return
        self._storage[name] = (
            Storage.DEVICE if name in self._device_managed else Storage.LOCAL
        )
        if validator is not None:
            self._validators[name] = validator
        self._add(name, item_type, value, writeable=True, validator=validator)

    def _make_onchange(self, name: str, validator: Validator | None):
        persisted = self._storage.get(name) is Storage.LOCAL

        if persisted or inspect.iscoroutinefunction(self.on_change):
            async def apply(item: Item, value: Any) -> None:
                if validator is not None and not validator(value):
                    return
                if self.on_change is not None:
                    accepted = self.on_change(self, name, value)
                    if inspect.isawaitable(accepted):
                        accepted = await accepted
                    if accepted is False:
                        return
                if not await self._persist(name, value):
                    return
                item.set_local_value(value)

            return apply

        def apply(value: Any) -> bool:
            if validator is not None and not validator(value):
                return False
            if self.on_change is None:
                return True
            result = self.on_change(self, name, value)
            if inspect.isawaitable(result):
                raise TypeError("on_change must consistently be synchronous or asynchronous")
            return result is not False

        return apply


class InputOutputChannel(InOut):
    """Optional channel-wide configuration for bidirectional hardware."""

    def __init__(
        self,
        channel: str,
        direction: ChannelDirection = ChannelDirection.UNDEFINED,
        *,
        on_change: ChangeHandler | None = None,
        device_managed: Iterable[str] | None = None,
    ):
        super().__init__(channel, "Channel", on_change, device_managed)
        self._add_setting(
            "Direction",
            IntegerItem,
            ChannelDirection(direction),
            validator=lambda value: value in (-1, 0, 1),
        )


class SwitchableOutput(InOut):
    def __init__(
        self,
        channel: str,
        name: str,
        settings: SwitchableOutputSettings,
        *,
        status: SwitchableOutputStatus = SwitchableOutputStatus.OFF,
        state: OptionalValue = UNSET,
        dimming: OptionalValue = UNSET,
        light_controls: OptionalValue = UNSET,
        measurement: OptionalValue = UNSET,
        auto: OptionalValue = UNSET,
        temperature: OptionalValue = UNSET,
        voltage: OptionalValue = UNSET,
        current: OptionalValue = UNSET,
        on_change: ChangeHandler | None = None,
        device_managed: Iterable[str] | None = None,
    ):
        super().__init__(channel, "SwitchableOutput", on_change, device_managed)
        status = SwitchableOutputStatus(status)
        settings_writeable = settings.settings_writeable
        self._add("State", IntegerItem, state, writeable=True)
        self._add("Dimming", DoubleItem, dimming, writeable=True)
        self._add("LightControls", IntegerArrayItem, light_controls, writeable=True)
        self._add("Measurement", DoubleItem, measurement)
        self._add("Name", TextItem, name)
        self._add("Status", IntegerItem, status)
        self._add("Auto", IntegerItem, auto, writeable=True, validator=lambda value: value in (0, 1))
        self._add("Temperature", DoubleItem, temperature)
        self._add("Voltage", DoubleItem, voltage)
        self._add("Current", DoubleItem, current)

        self._add("Settings/Adjustable", IntegerItem, settings.adjustable)
        self._add_setting(
            "Settings/Group", TextItem, settings.group, configurable=settings_writeable
        )
        self._add_setting(
            "Settings/CustomName",
            TextItem,
            settings.custom_name,
            configurable=settings_writeable,
        )
        self._add_setting(
            "Settings/ShowUIControl",
            IntegerItem,
            settings.show_ui_control,
            configurable=settings_writeable,
            validator=lambda value: _in_flag_range(value, UIVisibility),
        )
        self._add_setting(
            "Settings/Type",
            IntegerItem,
            settings.output_type,
            configurable=settings_writeable and settings.type_configurable,
            validator=settings.supports_type,
        )
        self._add("Settings/ValidTypes", IntegerItem, settings.valid_types)
        self._add_setting(
            "Settings/Function",
            IntegerItem,
            settings.function,
            configurable=settings_writeable and settings.function_configurable,
            validator=settings.supports_function,
        )
        self._add("Settings/ValidFunctions", IntegerItem, settings.valid_functions)
        self._add("Settings/FuseRating", DoubleItem, settings.fuse_rating)
        self._add("Settings/DimmingMin", DoubleItem, settings.dimming_min)
        self._add("Settings/DimmingMax", DoubleItem, settings.dimming_max)
        self._add("Settings/StepSize", DoubleItem, settings.step_size)
        self._add("Settings/Decimals", IntegerItem, settings.decimals)
        self._add("Settings/Unit", TextItem, settings.unit)
        self._add_setting(
            "Settings/Polarity",
            IntegerItem,
            settings.polarity,
            configurable=settings_writeable,
        )
        self._add_setting(
            "Settings/StartupState",
            IntegerItem,
            settings.startup_state,
            configurable=settings_writeable,
        )
        self._add_setting(
            "Settings/StartupDimming",
            DoubleItem,
            settings.startup_dimming,
            configurable=settings_writeable,
        )
        self._add_setting(
            "Settings/DimCurve",
            IntegerItem,
            settings.dim_curve,
            configurable=settings_writeable,
        )
        self._add_setting(
            "Settings/OutputLimitMin",
            DoubleItem,
            settings.output_limit_min,
            configurable=settings_writeable,
        )
        self._add_setting(
            "Settings/OutputLimitMax",
            DoubleItem,
            settings.output_limit_max,
            configurable=settings_writeable,
        )
        self._add_setting(
            "Settings/FuseDetection",
            IntegerItem,
            settings.fuse_detection,
            configurable=settings_writeable,
        )
        self._add("Settings/Labels", TextArrayItem, settings.labels)


class GenericInput(InOut):
    def __init__(
        self,
        channel: str,
        name: str,
        settings: GenericInputSettings,
        *,
        value: OptionalValue = UNSET,
        value_type: type[IntegerItem] | type[DoubleItem] = DoubleItem,
        event: GenericInputEvent | None | _Unset = UNSET,
        status: GenericInputStatus = GenericInputStatus.OK,
        on_change: ChangeHandler | None = None,
        device_managed: Iterable[str] | None = None,
    ):
        super().__init__(channel, "GenericInput", on_change, device_managed)
        event = _optional_flag(event, GenericInputEvent)
        status = GenericInputStatus(status)
        if value_type not in (IntegerItem, DoubleItem):
            raise ValueError("value_type must be IntegerItem or DoubleItem")
        self._add("Value", value_type, value)
        self._add("Event", IntegerItem, event)
        self._add("Status", IntegerItem, status)
        self._add("Name", TextItem, name)

        self._add_setting("Settings/Group", TextItem, settings.group)
        self._add_setting("Settings/CustomName", TextItem, settings.custom_name)
        self._add_setting(
            "Settings/ShowUIInput",
            IntegerItem,
            settings.show_ui_input,
            validator=lambda value: _in_flag_range(value, UIVisibility),
        )
        self._add_setting(
            "Settings/Type",
            IntegerItem,
            settings.input_type,
            configurable=settings.type_configurable,
            validator=settings.supports_type,
        )
        self._add("Settings/ValidTypes", IntegerItem, settings.valid_types)
        self._add("Settings/Unit", TextItem, settings.unit)
        self._add("Settings/Labels", TextArrayItem, settings.labels)
        self._add("Settings/PrimaryLabel", TextItem, settings.primary_label)
        self._add("Settings/RangeMax", DoubleItem, settings.range_max)
        self._add("Settings/RangeMin", DoubleItem, settings.range_min)
        self._add("Settings/Decimals", IntegerItem, settings.decimals)
        self._add_setting("Settings/Invert", IntegerItem, settings.invert)
        self._add_setting(
            "Settings/DigitalInputMode", IntegerItem, settings.digital_input_mode
        )


class InOutServiceMixin:
    """Keeps track of the channels registered on a service, by path."""

    @property
    def _inouts(self) -> dict[str, InOut]:
        return self.__dict__.setdefault("_inout_registry", {})

    def add_inout(self, inout: InOut) -> None:
        existing = self._inouts.get(inout.path)
        if existing is inout:
            return
        if existing is not None:
            raise ValueError(f"channel already registered: {inout.path}")
        inout.register(self)
        self._inouts[inout.path] = inout

    def remove_inout(self, inout: InOut | str) -> None:
        path = inout if isinstance(inout, str) else inout.path
        try:
            registered = self._inouts[path]
        except KeyError:
            raise KeyError(f"channel is not registered: {path}") from None
        if not isinstance(inout, str) and registered is not inout:
            raise ValueError(f"a different channel is registered at {path}")
        registered.deregister()
        del self._inouts[path]

    def get_inout(self, path: str) -> InOut | None:
        return self._inouts.get(path)

    @property
    def inouts(self) -> tuple[InOut, ...]:
        return tuple(self._inouts.values())


def _settings_segment(value: str) -> str:
    """Setting paths become XML tags, and localsettings rejects a leading underscore."""
    segment = re.sub(r"[^A-Za-z0-9_]+", "_", value).strip("_")
    return segment or "unknown"


def _plain(value: Any) -> Any:
    """localsettings only stores int, float and str."""
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return int(value)
    if isinstance(value, float):
        return float(value)
    return str(value)


class LocalSettingsStore:
    """Keeps InOut channel settings in localsettings below a device prefix."""

    def __init__(self, settings: SettingsService, prefix: str):
        self.settings = settings
        self.prefix = prefix
        self._paths: dict[str, str] = {}
        self._owners: dict[str, tuple[InOut, str]] = {}

    def path_for(self, inout: InOut, name: str) -> str:
        kind, channel = inout.path.strip("/").split("/", 1)
        leaf = name.rsplit("/", 1)[-1]
        return f"{self.prefix}/{kind}/{_settings_segment(channel)}/{leaf}"

    async def load(self, inout: InOut, names: tuple[str, ...]) -> dict[str, Any]:
        definitions = []
        for name in names:
            default = inout.get(name)
            if default is None:
                logger.warning("%s/%s: no default to store", inout.path, name)
                continue
            path = self.path_for(inout, name)
            self._paths[f"{inout.path}/{name}"] = path
            self._owners[path] = (inout, name)
            definitions.append(Setting(path, _plain(default)))

        if not definitions:
            return {}

        try:
            await self.settings.add_settings(*definitions)
        except Exception:
            logger.exception("%s: failed to add settings", inout.path)

        restored = {}
        for name in names:
            path = self._paths.get(f"{inout.path}/{name}")
            if path is None:
                continue
            value = self.settings.get_value(path)
            if value is not None:
                restored[name] = value
        return restored

    async def save(self, inout: InOut, name: str, value: Any) -> bool:
        path = self._paths.get(f"{inout.path}/{name}")
        if path is None:
            logger.warning("%s/%s: not registered for storage", inout.path, name)
            return False
        return await self.settings.set_value(path, _plain(value)) == 0

    def handle_external_change(self, path: str, value: Any) -> bool:
        """Reflect a change made elsewhere, e.g. from VRM, without storing it again."""
        owner = self._owners.get(path)
        if owner is None:
            return False
        inout, name = owner
        try:
            inout.update(name, value)
        except KeyError:
            return False
        return True
