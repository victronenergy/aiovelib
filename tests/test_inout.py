from __future__ import annotations

import asyncio

import pytest

from aiovelib.inout import (
    BinarySetting,
    CAPABILITIES_PATH,
    ChannelDirection,
    DigitalInputMode,
    GenericInputEvent,
    GenericInput,
    GenericInputSettings,
    GenericInputType,
    GenericInputTypeMask,
    InOutCapabilities,
    InputOutputChannel,
    ReservedLabel,
    ReservedUnit,
    SwitchFunction,
    SwitchFunctionMask,
    SwitchableOutput,
    SwitchableOutputSettings,
    SwitchableOutputStatus,
    SwitchableOutputType,
    SwitchableOutputTypeMask,
    InOutServiceMixin,
    UIVisibility,
    add_capabilities,
)
from aiovelib.service import IntegerItem
from aiovelib.test.service import MockService


def test_register_multiple_channels_and_deregister_one():
    service = MockService('com.victronenergy.test')
    output = SwitchableOutput(
        'relay_1',
        'Relay 1',
        SwitchableOutputSettings(output_type=1, valid_types=0b110),
        state=0,
    )
    input_ = GenericInput(
        'temperature',
        'Room temperature',
        GenericInputSettings(
            input_type=3,
            valid_types=0b1000,
            unit='/Temperature',
            range_min=-20,
            range_max=80,
        ),
        value=21.5,
    )

    output.register(service)
    input_.register(service)

    assert service['/SwitchableOutput/relay_1/State'] == 0
    assert service['/GenericInput/temperature/Value'] == 21.5
    assert '/GenericInput/temperature/Settings/RangeMax' in service.objects

    output.deregister()

    assert not any(path.startswith(output.path) for path in service.objects)
    assert '/GenericInput/temperature/Value' in service.objects


def test_update_bypasses_control_callback():
    changes = []

    def on_change(channel, name, value):
        changes.append((channel, name, value))
        return value in (0, 1)

    output = SwitchableOutput(
        'relay',
        'Relay',
        SwitchableOutputSettings(output_type=1, valid_types=0b10),
        state=0,
        on_change=on_change,
    )
    service = MockService('com.victronenergy.test')
    output.register(service)

    output.update('State', 1)
    assert changes == []
    assert output.get('State') == 1

    assert not output.control('State', 2)
    assert output['State'] == 1
    assert changes[-1][1:] == ('State', 2)

    assert output.control('State', 0)
    assert output['State'] == 0


async def test_async_control_callback_applies_accepted_value():
    async def on_change(channel, name, value):
        await asyncio.sleep(0)
        return value <= 100

    output = SwitchableOutput(
        'dimmer',
        'Dimmer',
        SwitchableOutputSettings(output_type=2, valid_types=0b100),
        dimming=10,
        on_change=on_change,
    )
    service = MockService('com.victronenergy.test')
    output.register(service)

    assert output.control('Dimming', 75)
    assert output['Dimming'] == 10
    await asyncio.sleep(0.01)
    assert output['Dimming'] == 75

    assert output.control('Dimming', 101)
    await asyncio.sleep(0.01)
    assert output['Dimming'] == 75


def test_registration_rejects_path_collision_without_partial_add():
    service = MockService('com.victronenergy.test')
    service.add_item(IntegerItem('/SwitchableOutput/relay/State', 1))
    output = SwitchableOutput(
        'relay',
        'Relay',
        SwitchableOutputSettings(output_type=1, valid_types=0b10),
        state=0,
    )

    with pytest.raises(ValueError):
        output.register(service)

    assert list(service.objects) == ['/SwitchableOutput/relay/State']
    assert not output.is_registered


def test_optional_paths_are_absent_and_unknown_updates_fail():
    input_ = GenericInput(
        'contact',
        'Door',
        GenericInputSettings(input_type=0, valid_types=1),
        value=0,
        value_type=IntegerItem,
    )

    assert '/GenericInput/contact/Event' not in input_.paths
    assert isinstance(input_._items['/GenericInput/contact/Value'], IntegerItem)
    with pytest.raises(KeyError):
        input_.update('Event', 1)


def test_configuration_enums_accept_named_and_unknown_values():
    output_settings = SwitchableOutputSettings(
        output_type=SwitchableOutputType.TOGGLE,
        valid_types=0b10,
        function=99,
    )
    input_settings = GenericInputSettings(
        input_type=GenericInputType.DISCRETE,
        valid_types=0b1,
        digital_input_mode=DigitalInputMode.TOGGLE_SWITCH,
    )

    assert output_settings.output_type is SwitchableOutputType.TOGGLE
    assert isinstance(output_settings.function, SwitchFunction)
    assert output_settings.function.name == 'UNKNOWN_99'
    assert input_settings.digital_input_mode is DigitalInputMode.TOGGLE_SWITCH


def test_bitmask_flags_combine_and_preserve_unknown_bits():
    output_settings = SwitchableOutputSettings(
        output_type=SwitchableOutputType.TOGGLE,
        valid_types=(
            SwitchableOutputTypeMask.TOGGLE
            | SwitchableOutputTypeMask.DIMMABLE
        ),
        valid_functions=(
            SwitchFunctionMask.MANUAL
            | SwitchFunctionMask.TEMPERATURE
        ),
        show_ui_control=UIVisibility.LOCAL | UIVisibility.REMOTE | UIVisibility.WATCH,
    )
    input_settings = GenericInputSettings(
        input_type=GenericInputType.DISCRETE,
        valid_types=GenericInputTypeMask.DISCRETE,
    )
    output = SwitchableOutput(
        'relay',
        'Relay',
        output_settings,
        status=SwitchableOutputStatus.ON | SwitchableOutputStatus.BYPASSED,
    )
    input_ = GenericInput(
        'button',
        'Button',
        input_settings,
        event=GenericInputEvent.SINGLE_TAP | GenericInputEvent.TOGGLE,
    )

    assert output_settings.valid_types & SwitchableOutputTypeMask.DIMMABLE
    assert int(output_settings.valid_functions) == (1 << 2) | (1 << 4)
    assert output['Status'] == 0x49
    assert input_['Event'] == 0x03

    unknown = SwitchableOutputTypeMask(1 << 20)
    assert int(unknown) == 1 << 20


def test_capabilities_determine_available_paths():
    toggle = SwitchableOutput(
        'toggle',
        'Toggle',
        SwitchableOutputSettings(
            output_type=SwitchableOutputType.TOGGLE,
            valid_types=(
                SwitchableOutputTypeMask.TOGGLE
                | SwitchableOutputTypeMask.MOMENTARY
            ),
        ),
        state=0,
    )
    dimmer = SwitchableOutput(
        'dimmer',
        'Dimmer',
        SwitchableOutputSettings(
            output_type=SwitchableOutputType.DIMMABLE,
            valid_types=SwitchableOutputTypeMask.DIMMABLE,
        ),
        state=0,
        dimming=50,
    )
    rgb = SwitchableOutput(
        'rgb',
        'RGB',
        SwitchableOutputSettings(
            output_type=SwitchableOutputType.RGB,
            valid_types=SwitchableOutputTypeMask.RGB,
        ),
        state=0,
        light_controls=[0, 0, 100, 0, 0],
    )

    assert f'{toggle.path}/Dimming' not in toggle.paths
    assert f'{toggle.path}/LightControls' not in toggle.paths
    assert f'{toggle.path}/Settings/ShowUIControl' not in toggle.paths
    assert f'{dimmer.path}/Dimming' in dimmer.paths
    assert f'{dimmer.path}/LightControls' not in dimmer.paths
    assert f'{rgb.path}/LightControls' in rgb.paths
    assert f'{rgb.path}/Dimming' not in rgb.paths


async def test_type_and_function_writes_are_limited_by_capability_masks():
    output = SwitchableOutput(
        'relay',
        'Relay',
        SwitchableOutputSettings(
            output_type=SwitchableOutputType.TOGGLE,
            valid_types=(
                SwitchableOutputTypeMask.TOGGLE
                | SwitchableOutputTypeMask.MOMENTARY
            ),
            function=SwitchFunction.MANUAL,
            valid_functions=SwitchFunctionMask.MANUAL,
        ),
        state=0,
    )
    output.register(MockService('com.victronenergy.test'))

    assert output.control('Settings/Type', SwitchableOutputType.MOMENTARY)
    await asyncio.sleep(0)
    assert output.control('Settings/Type', SwitchableOutputType.DIMMABLE)
    await asyncio.sleep(0)
    assert output['Settings/Type'] == SwitchableOutputType.MOMENTARY
    assert not output.control('Settings/Function', SwitchFunction.ALARM)
    await asyncio.sleep(0)
    assert output['Settings/Function'] == SwitchFunction.MANUAL


def test_optional_path_can_be_invalidated_and_reactivated():
    output = SwitchableOutput(
        'automatic',
        'Automatic output',
        SwitchableOutputSettings(
            output_type=SwitchableOutputType.THREE_STATE_SWITCH,
            valid_types=SwitchableOutputTypeMask.THREE_STATE_SWITCH,
        ),
        state=0,
        auto=0,
    )
    service = MockService('com.victronenergy.test')
    output.register(service)

    output.invalidate('Auto')
    assert output['Auto'] is None
    output.update('Auto', 1)
    assert output['Auto'] == 1


async def test_ui_visibility_accepts_the_watch_bit():
    output = SwitchableOutput(
        'relay',
        'Relay',
        SwitchableOutputSettings(
            output_type=SwitchableOutputType.TOGGLE,
            valid_types=SwitchableOutputTypeMask.TOGGLE,
            show_ui_control=UIVisibility.LOCAL,
        ),
        state=0,
    )
    input_ = GenericInput(
        'button',
        'Button',
        GenericInputSettings(
            input_type=GenericInputType.DISCRETE,
            valid_types=GenericInputTypeMask.DISCRETE,
            show_ui_input=UIVisibility.LOCAL,
        ),
        value=0,
        value_type=IntegerItem,
    )
    output.register(MockService('com.victronenergy.test'))
    input_.register(MockService('com.victronenergy.test2'))

    assert output.control('Settings/ShowUIControl', UIVisibility.WATCH)
    await asyncio.sleep(0)
    assert output['Settings/ShowUIControl'] == 0b1000
    assert input_.control('Settings/ShowUIInput', 0b1111)
    await asyncio.sleep(0)
    assert output.control('Settings/ShowUIControl', 16)
    await asyncio.sleep(0)


def test_active_type_and_function_must_match_capabilities():
    with pytest.raises(ValueError):
        SwitchableOutputSettings(
            output_type=SwitchableOutputType.DIMMABLE,
            valid_types=SwitchableOutputTypeMask.TOGGLE,
        )

    with pytest.raises(ValueError):
        SwitchableOutputSettings(
            output_type=SwitchableOutputType.TOGGLE,
            valid_types=SwitchableOutputTypeMask.TOGGLE,
            function=SwitchFunction.ALARM,
            valid_functions=SwitchFunctionMask.MANUAL,
        )


def test_adjustable_zero_makes_all_settings_read_only():
    output = SwitchableOutput(
        'fixed',
        'Fixed output',
        SwitchableOutputSettings(
            output_type=SwitchableOutputType.DIMMABLE,
            valid_types=SwitchableOutputTypeMask.DIMMABLE,
            adjustable=BinarySetting.DISABLED,
            dimming_min=0,
            dimming_max=100,
        ),
        dimming=50,
    )
    output.register(MockService('com.victronenergy.test'))

    assert not output._item('Settings/Type').writeable
    assert not output._item('Settings/Group').writeable
    assert not output._item('Settings/DimmingMin').writeable
    assert not output.control('Settings/Type', SwitchableOutputType.TOGGLE)
    assert output['Settings/Type'] == SwitchableOutputType.DIMMABLE
    assert output._item('Dimming').writeable


async def test_bidirectional_channel_replaces_branch_but_keeps_direction():
    service = MockService('com.victronenergy.test')
    direction = InputOutputChannel('0', ChannelDirection.OUTPUT)
    output = SwitchableOutput(
        '0',
        'Channel 0',
        SwitchableOutputSettings(
            output_type=SwitchableOutputType.DIMMABLE,
            valid_types=SwitchableOutputTypeMask.DIMMABLE,
        ),
        dimming=50,
    )
    input_ = GenericInput(
        '0',
        'Channel 0',
        GenericInputSettings(
            input_type=GenericInputType.VALUE,
            valid_types=GenericInputTypeMask.VALUE,
        ),
        value=50,
    )

    direction.register(service)
    output.register(service)
    output.deregister()
    input_.register(service)

    assert direction.control('Direction', ChannelDirection.INPUT)
    await asyncio.sleep(0)
    assert direction['Direction'] == ChannelDirection.INPUT
    assert not any(path.startswith(output.path) for path in service.objects)
    assert '/GenericInput/0/Value' in service.objects
    assert '/Channel/0/Direction' in service.objects


def test_reserved_keywords_serialize_to_wire_values():
    input_ = GenericInput(
        'temperature',
        'Temperature',
        GenericInputSettings(
            input_type=GenericInputType.TEMPERATURE,
            valid_types=GenericInputTypeMask.TEMPERATURE,
            unit=ReservedUnit.TEMPERATURE,
            labels=[ReservedLabel.LOW, 'Comfortable', ReservedLabel.HIGH],
        ),
        value=21.5,
    )

    assert input_['Settings/Unit'] == '/Temperature'
    assert input_['Settings/Labels'] == (
        ['/low', 'Comfortable', '/high']
    )


def test_label_aware_value_formatting():
    output = SwitchableOutput(
        'dropdown',
        'Dropdown',
        SwitchableOutputSettings(
            output_type=SwitchableOutputType.DROPDOWN,
            valid_types=SwitchableOutputTypeMask.DROPDOWN,
            labels=['Off', 'Eco', 'On'],
        ),
        dimming=0,
    )

    assert output.label_for(1) == 'Eco'
    assert output.format_value('Dimming') == '0.0 (Off)'
    assert output.format_value('Dimming', 2) == '2 (On)'
    assert output.format_value('Dimming', 1.5) == '1.5'
    assert output.format_value('Status', 0) == '0'


def test_value_formatting_includes_unit_and_precision():
    input_ = GenericInput(
        'voltage',
        'Voltage',
        GenericInputSettings(
            input_type=GenericInputType.VALUE,
            valid_types=GenericInputTypeMask.VALUE,
            unit='V',
            decimals=2,
        ),
        value=12.4,
    )

    assert input_.unit_for('Value') == 'V'
    assert input_.unit_for('Status') is None
    assert input_.format_value('Value') == '12.40 V'
    assert input_.format_value('Value', 13) == '13.00 V'

    temperature = GenericInput(
        'temperature',
        'Temperature',
        GenericInputSettings(
            input_type=GenericInputType.TEMPERATURE,
            valid_types=GenericInputTypeMask.TEMPERATURE,
            unit=ReservedUnit.TEMPERATURE,
        ),
        value=21.5,
    )
    assert temperature.format_value('Value') == '21.5 /Temperature'


def test_capabilities_are_published_on_plain_service_registration():
    service = MockService('com.victronenergy.test')
    input_ = GenericInput(
        'button',
        'Button',
        GenericInputSettings(
            input_type=GenericInputType.DISCRETE,
            valid_types=GenericInputTypeMask.DISCRETE,
        ),
        value=0,
        value_type=IntegerItem,
    )

    input_.register(service)

    assert service.objects[CAPABILITIES_PATH].value == (
        InOutCapabilities.WATCH_UI_VISIBILITY
    )


def test_service_mixin_tracks_channels_by_path():
    class InOutService(InOutServiceMixin, MockService):
        pass

    service = InOutService('com.victronenergy.test')
    settings = SwitchableOutputSettings(output_type=1, valid_types=0b10)
    first = SwitchableOutput('relay', 'First', settings, state=0)
    second = SwitchableOutput('relay', 'Second', settings, state=0)

    service.add_inout(first)
    service.add_inout(first)
    with pytest.raises(ValueError):
        service.add_inout(second)
    with pytest.raises(ValueError):
        service.remove_inout(second)

    assert service.inouts == (first,)
    service.remove_inout(first.path)
    assert service.get_inout(first.path) is None
    assert '/SwitchableOutput/relay/State' not in service.objects
    with pytest.raises(KeyError):
        service.remove_inout(first.path)
