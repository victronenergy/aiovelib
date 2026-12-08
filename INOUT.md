# Switchable outputs and generic inputs

The `SwitchableOutput` and `GenericInput` classes in `aiovelib.inout` represent one
channel each. Optional constructor values are omitted from D-Bus; passing
`None` creates an invalid D-Bus value instead.

```python
from aiovelib.service import IntegerItem
from aiovelib.inout import (
	ChannelDirection,
	GenericInput,
	GenericInputSettings,
	GenericInputType,
	GenericInputTypeMask,
	InputOutputChannel,
	ReservedLabel,
	SwitchableOutput,
	SwitchableOutputSettings,
	SwitchableOutputType,
	SwitchableOutputTypeMask,
	UIVisibility,
)


async def set_output(channel, name, value):
	accepted = await device.set_switch(channel.channel, name, value)
	return accepted


relay = SwitchableOutput(
	"relay_1",
	"Cabin light",
	SwitchableOutputSettings(
		output_type=SwitchableOutputType.TOGGLE,
		valid_types=(
			SwitchableOutputTypeMask.TOGGLE
			| SwitchableOutputTypeMask.DIMMABLE
		),
		show_ui_control=UIVisibility.LOCAL | UIVisibility.REMOTE,
	),
	state=0,
	on_change=set_output,
)
door = GenericInput(
	"door",
	"Companionway door",
	GenericInputSettings(
		input_type=GenericInputType.DISCRETE,
		valid_types=GenericInputTypeMask.DISCRETE,
		labels=[ReservedLabel.CLOSED, ReservedLabel.OPEN],
	),
	value=0,
	value_type=IntegerItem,
)

service.add_inout(relay)
service.add_inout(door)

relay.update("State", 1)       # Publish state received from the device.
current_state = relay["State"] # Query the cached value.
relay.control("State", 0)      # Use the same handler as a D-Bus write.

service.remove_inout(relay)
service.remove_inout(door.path)
```

`add_inout()` and `remove_inout()` are provided by `InOutServiceMixin`; mix it
into your service class (`class MyService(InOutServiceMixin, Service)`), or call
`channel.register(service)` and `channel.deregister()` directly.

Channels can be added before or after the service connects to D-Bus. Paths are
exported when added and unexported when removed. An `on_change` handler may be
synchronous or asynchronous; return `False` to reject a write. Bitmask members
can be combined with `|`, and unknown bits are preserved for forward
compatibility.

Operational paths are opt-in and should follow the device capability. A basic
switch normally provides `state`, a dimmer additionally provides `dimming`, and
an RGB/CCT/RGBW output provides `light_controls`. Settings such as
`dimming_min`, `unit`, and `labels` should likewise only be passed when they
apply to that output type. Omitted values do not create a D-Bus path.

`output_type` selects the active UI control, while `valid_types` declares which
types the hardware supports. Changing `Settings/Type` is accepted only when its
flag is present in `valid_types`; it does not add or remove operational paths.
The same rule applies to `function` and `valid_functions`.

```python
dimmer = SwitchableOutput(
	"dimmer_1",
	"Saloon lights",
	SwitchableOutputSettings(
		output_type=SwitchableOutputType.DIMMABLE,
		valid_types=SwitchableOutputTypeMask.DIMMABLE,
		dimming_min=10,
		dimming_max=100,
	),
	state=0,
	dimming=50,
)

rgb_light = SwitchableOutput(
	"rgb_1",
	"Accent lights",
	SwitchableOutputSettings(
		output_type=SwitchableOutputType.RGB,
		valid_types=SwitchableOutputTypeMask.RGB,
	),
	state=0,
	light_controls=[0, 100, 100, 0, 0],
)
```

For an optional path that remains exported, use `invalidate()` to publish an
invalid D-Bus value and `update()` to reactivate it. This matches the Shelly
three-state behavior for `Auto`:

```python
output.invalidate("Auto")
output.update("Auto", 1)
```

Hardware that can change a physical channel between output and input can expose
the optional channel-wide `/Channel/x/Direction` path. Keep that object
registered while replacing the active output/input branch:

```python
direction = InputOutputChannel("0", ChannelDirection.OUTPUT)
service.add_inout(direction)
service.add_inout(output)

# After the device accepts the direction change:
service.remove_inout(output)
service.add_inout(input_)
direction.update("Direction", ChannelDirection.INPUT)
```

Dedicated switching modules may additionally expose module-wide `/State` and
`/ModuleVoltage` paths directly on the service. They do not belong to an
individual `SwitchableOutput` or `GenericInput` object.

A focused runnable service with one channel for every switchable-output and
generic-input type is available in
[examples/inout_service.py](examples/inout_service.py). It logs every writable
D-Bus change with its path and old/new values:

```bash
python examples/inout_service.py --dbus session
```

Use `ReservedUnit` for the system-wide `/Speed`, `/Temperature`, and `/Volume`
units, and `ReservedLabel` for translated labels such as `OPEN`, `CLOSED`,
`OFF`, and `ON`. Custom strings can be mixed with reserved label members.

For dropdowns and labeled discrete inputs, `label_for(value)` returns the
configured label. `format_value(name, value)` applies `Settings/Decimals` and
combines the value, label, and `Settings/Unit` for logs, for example
`1 (Eco)` or `12.50 A`. Reserved units remain visible as their API keyword,
such as `21.5 /Temperature`, because the selected system display unit is not
known to the service. The example uses this formatter for D-Bus writes.

Activate multiple flags by combining them with the bitwise OR operator (`|`):

```python
supported_types = (
	SwitchableOutputTypeMask.TOGGLE
	| SwitchableOutputTypeMask.DIMMABLE
	| SwitchableOutputTypeMask.BASIC_SLIDER
)

visible_on = UIVisibility.LOCAL | UIVisibility.REMOTE

settings = SwitchableOutputSettings(
	output_type=SwitchableOutputType.TOGGLE,
	valid_types=supported_types,
	show_ui_control=visible_on,
)
```

## Persisting user settings

User-configurable settings (for example `Settings/CustomName`, `Settings/Group`,
or `Settings/Type` when more than one type is valid) are persisted. Settings the
device itself keeps can be listed in the channel's `device_managed` argument;
their writes are left to `on_change`. Everything else is stored locally through
a `SettingsStore`. `LocalSettingsStore` stores the values in localsettings below
a device prefix:

```python
store = LocalSettingsStore(settings, "/Settings/Devices/mydevice")
await relay.restore(store)  # before add_inout(), so no default is published
service.add_inout(relay)
```

Forward localsettings changes made elsewhere, for example from VRM, with
`store.handle_external_change(path, value)`.
