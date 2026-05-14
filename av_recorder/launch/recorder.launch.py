import os
from ament_index_python.packages import get_package_share_directory
from launch import LaunchDescription
from launch.actions import DeclareLaunchArgument
from launch.substitutions import LaunchConfiguration
from launch_ros.actions import Node

def generate_launch_description():
    default_config_file = os.path.join(
        get_package_share_directory('av_recorder'),
        'config',
        'recorder.yaml'
    )
    config_file_arg = DeclareLaunchArgument(
        'config_file',
        default_value=default_config_file,
        description='Recorder parameter YAML file'
    )
    joystick_topic_arg = DeclareLaunchArgument(
        'joystick_topic',
        default_value='/joystick',
        description='Joystick topic used by bag_recorder for record control'
    )
    record_button_arg = DeclareLaunchArgument(
        'record_button',
        default_value='2',
        description='Joystick button index used to toggle recording'
    )

    return LaunchDescription([
        config_file_arg,
        joystick_topic_arg,
        record_button_arg,
        Node(
            package='av_recorder',
            executable='bag_recorder_native',
            name='recorder',
            output='screen',
            parameters=[
                LaunchConfiguration('config_file'),
                {
                    'joystick_topic': LaunchConfiguration('joystick_topic'),
                    'record_button': LaunchConfiguration('record_button'),
                }
            ],
        )
    ])