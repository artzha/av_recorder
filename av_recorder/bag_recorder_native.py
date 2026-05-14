#!/usr/bin/env python3

"""
ROS2 Bag Recorder Node
Controls `ros2 bag record` as a subprocess, triggered by joystick button or
the /record Bool topic.  All DDS subscription management, type discovery, and
serialization are delegated to the subprocess — this node only manages process
lifecycle and exposes control/status topics.
"""

import signal
import subprocess
import rclpy
from rclpy.node import Node
from rclpy.executors import MultiThreadedExecutor
from rclpy.callback_groups import ReentrantCallbackGroup
from std_msgs.msg import Bool, String, Int32
from sensor_msgs.msg import Joy
from datetime import datetime
import os
import threading
import time
import json


class BagRecorder(Node):
    """Node for managing ROS2 bag recording via a ros2 bag record subprocess."""

    def __init__(self):
        super().__init__('bag_recorder')
        default_topics = [
            '/status',
            '/autonomy_arbiter/enabled',
            '/velodyne_points',
            '/imu',
            '/odometry',
            '/lio_prediction',
            '/robot_description',
            '/scan',
            '/tf',
            '/tf_static',
            '/navigation/cmd_vel',
            '/cmd_vel',
            '/joint_states',
            '/joystick',
            '/joy',
            '/odom',
            '/imuodom_path',
            '/laser_odometry',
            '/vectornav/imu',
            '/vectornav/imu_uncompensated',
            '/vectornav/magnetic',
            '/vectornav/gps',
            '/camera/rgb/image_raw/compressed',
            '/camera/depth/image_raw',
            '/rgb/image_raw',
            '/rgb/camera_info',
            '/depth_to_rgb/image_raw',
            '/depth_to_rgb/camera_info',
        ]
        self.declare_parameter('joystick_topic', '/joystick')
        self.declare_parameter('record_button', 2)
        self.declare_parameter('topics_to_record', default_topics)
        self.declare_parameter('bag_storage_path', '/spot_logs/arthurz')

        self.joystick_topic = self.get_parameter(
            'joystick_topic').get_parameter_value().string_value
        self.record_button_idx = self.get_parameter(
            'record_button').get_parameter_value().integer_value
        if self.record_button_idx < 0:
            self.get_logger().warn(
                f'Invalid record_button={self.record_button_idx}, using default 2')
            self.record_button_idx = 2

        configured_topics = list(self.get_parameter(
            'topics_to_record').get_parameter_value().string_array_value)
        self.topics_to_record = configured_topics if configured_topics else default_topics
        if not configured_topics:
            self.get_logger().warn(
                'topics_to_record parameter not loaded, using built-in default topic list')

        storage_path_param = self.get_parameter(
            'bag_storage_path').get_parameter_value().string_value
        if not storage_path_param:
            self.get_logger().warn(
                'bag_storage_path is empty, using /spot_logs/arthur')
            storage_path_param = '/spot_logs/arthur'
        self.bag_storage_path = os.path.expanduser(storage_path_param)
        os.makedirs(self.bag_storage_path, exist_ok=True)

        # Recording state
        self.is_recording = False
        self.bag_proc: subprocess.Popen | None = None
        # Lock protects is_recording and bag_proc across the joystick callback
        # thread and the /record subscriber thread.
        self.recording_lock = threading.Lock()

        # Debounce: ignore joystick toggles within 1 s of the previous one.
        self._last_toggle_time: float = 0.0
        self._toggle_debounce_sec: float = 1.0

        # All control callbacks share one group; there are no high-rate
        # recording callbacks to contend with.
        self.control_callback_group = ReentrantCallbackGroup()

        # Subscribers
        self.record_sub = self.create_subscription(
            Bool, '/record', self.record_callback, 10,
            callback_group=self.control_callback_group,
        )
        self.joystick_sub = self.create_subscription(
            Joy, self.joystick_topic, self.joystick_callback, 10,
            callback_group=self.control_callback_group,
        )
        self.topic_list_sub = self.create_subscription(
            String, '/recorder/set_topics', self.set_topics_callback, 10,
            callback_group=self.control_callback_group,
        )

        # Publishers
        self.recording_status_pub = self.create_publisher(Int32, '/recording', 10)
        self.topics_list_pub = self.create_publisher(String, '/recorder/topics', 10)
        self.status_timer = self.create_timer(
            0.5, self.publish_status,
            callback_group=self.control_callback_group,
        )

        self.prev_record_button = 0

        self.get_logger().info('Bag Recorder Node initialized')
        self.get_logger().info(f'Recording directory: {self.bag_storage_path}')
        self.get_logger().info(
            f'Loaded {len(self.topics_to_record)} topics from configuration')
        self.get_logger().info(
            f'Joystick control topic: {self.joystick_topic}, '
            f'record button index: {self.record_button_idx}')
        self.publish_current_topics()

    def record_callback(self, msg):
        """Handle /record Bool messages to start/stop recording."""
        if msg.data and not self.is_recording:
            self.start_recording()
        elif not msg.data and self.is_recording:
            self.stop_recording()

    def joystick_callback(self, msg):
        """Toggle recording on the configured button's rising edge."""
        assert self.record_button_idx < len(msg.buttons), \
            'Record button index out of range'
        button_pressed = (
            msg.buttons[self.record_button_idx] == 1 and
            self.prev_record_button == 0
        )
        self.prev_record_button = msg.buttons[self.record_button_idx]
        if button_pressed:
            now = time.monotonic()
            if now - self._last_toggle_time < self._toggle_debounce_sec:
                self.get_logger().debug(
                    'Record button debounced (too soon after last toggle)')
                return
            self._last_toggle_time = now
            if self.is_recording:
                self.get_logger().info('Record button pressed - stopping recording')
                self.stop_recording()
            else:
                self.get_logger().info('Record button pressed - starting recording')
                self.start_recording()

    def set_topics_callback(self, msg):
        """Update the topic list via /recorder/set_topics (JSON array)."""
        try:
            new_topics = json.loads(msg.data)
            if isinstance(new_topics, list):
                with self.recording_lock:
                    if self.is_recording:
                        self.get_logger().warn('Cannot change topics while recording')
                        return
                    self.topics_to_record = new_topics
                    self.get_logger().info(f'Updated topics to record: {new_topics}')
                    self.publish_current_topics()
            else:
                self.get_logger().error('Invalid topic list format (expected JSON array)')
        except json.JSONDecodeError as e:
            self.get_logger().error(f'Failed to parse topic list: {e}')

    def publish_status(self):
        """Publish recording status: 1 = recording, 0 = idle."""
        msg = Int32()
        msg.data = 1 if self.is_recording else 0
        self.recording_status_pub.publish(msg)

    def publish_current_topics(self):
        """Publish the current configured topic list as a JSON array."""
        msg = String()
        msg.data = json.dumps(self.topics_to_record)
        self.topics_list_pub.publish(msg)

    def start_recording(self):
        """Launch a ros2 bag record subprocess for the configured topics."""
        with self.recording_lock:
            if self.is_recording:
                self.get_logger().warn('Already recording')
                return
            if not self.topics_to_record:
                self.get_logger().error(
                    'Cannot start recording: topics_to_record is empty.')
                return
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            bag_path = os.path.join(self.bag_storage_path, f'mission_{timestamp}')
            cmd = ['ros2', 'bag', 'record', '-o', bag_path] + self.topics_to_record
            try:
                self.bag_proc = subprocess.Popen(cmd)
                self.is_recording = True
                self.get_logger().info(
                    f'Started recording to {bag_path} (pid {self.bag_proc.pid})')
            except Exception as e:
                self.get_logger().error(f'Failed to start recording: {e}')
                self.bag_proc = None

    def stop_recording(self):
        """Send SIGINT to the bag record subprocess and wait for it to finish."""
        with self.recording_lock:
            if not self.is_recording:
                self.get_logger().warn('Not currently recording')
                return
            self.is_recording = False
            if self.bag_proc is not None:
                try:
                    self.bag_proc.send_signal(signal.SIGINT)
                    self.bag_proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    self.get_logger().warn(
                        'ros2 bag record did not stop within 10 s — killing')
                    self.bag_proc.kill()
                    self.bag_proc.wait()
                except Exception as e:
                    self.get_logger().error(f'Error stopping recording: {e}')
                finally:
                    self.bag_proc = None
            self.get_logger().info('Stopped recording')

    def destroy_node(self):
        """Stop any active recording before tearing down the node."""
        if self.is_recording:
            self.stop_recording()
        super().destroy_node()


def main(args=None):
    rclpy.init(args=args)
    recorder = BagRecorder()
    # MultiThreadedExecutor lets stop_recording() block on proc.wait() on one
    # thread while the status timer and other control callbacks keep running.
    executor = MultiThreadedExecutor(num_threads=2)
    executor.add_node(recorder)
    try:
        executor.spin()
    except KeyboardInterrupt:
        pass
    finally:
        executor.shutdown()
        recorder.destroy_node()
        if rclpy.ok():
            rclpy.shutdown()


if __name__ == '__main__':
    main()
