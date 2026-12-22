# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
import unittest
from io import BytesIO
import time
from threading import Lock
import weakref
from unittest.mock import Mock, ANY, call, patch

from cassandra import OperationTimedOut
from cassandra.cluster import Cluster
from cassandra.connection import (Connection, HEADER_DIRECTION_TO_CLIENT, ProtocolError,
                                  locally_supported_compressions, ConnectionHeartbeat, _Frame, Timer, TimerManager,
                                  ConnectionException, DefaultEndPoint, CrcMismatchException,
                                  segment_codec_lz4, segment_codec_no_compression)
from cassandra.marshal import uint8_pack, uint32_pack, int32_pack
from cassandra.protocol import (write_stringmultimap, write_int, write_string,
                                SupportedMessage, ReadyMessage, ProtocolHandler)
from cassandra.segment import Segment

from tests.util import wait_until


class ConnectionTest(unittest.TestCase):

    def make_connection(self):
        c = Connection(DefaultEndPoint('1.2.3.4'))
        c._socket = Mock()
        c._socket.send.side_effect = lambda x: len(x)
        return c

    def make_header_prefix(self, message_class, version=Connection.protocol_version, stream_id=0):
        if Connection.protocol_version < 3:
            return bytes().join(map(uint8_pack, [
                0xff & (HEADER_DIRECTION_TO_CLIENT | version),
                0,  # flags (compression)
                stream_id,
                message_class.opcode  # opcode
            ]))
        else:
            return bytes().join(map(uint8_pack, [
                0xff & (HEADER_DIRECTION_TO_CLIENT | version),
                0,  # flags (compression)
                0,  # MSB for v3+ stream
                stream_id,
                message_class.opcode  # opcode
            ]))

    def make_options_body(self):
        options_buf = BytesIO()
        write_stringmultimap(options_buf, {
            'CQL_VERSION': ['3.0.1'],
            'COMPRESSION': []
        })
        return options_buf.getvalue()

    def make_error_body(self, code, msg):
        buf = BytesIO()
        write_int(buf, code)
        write_string(buf, msg)
        return buf.getvalue()

    def make_msg(self, header, body=""):
        return header + uint32_pack(len(body)) + body

    def make_checksumming_connection(self, codec):
        c = self.make_connection()
        c._enable_checksumming()
        c._segment_codec = codec
        c.defunct = Mock()
        received = []
        c.process_msg = lambda frame, body: received.append((frame.stream, body))
        return c, received

    def make_segment(self, codec, *messages):
        buf = BytesIO()
        codec.encode(buf, b''.join(self.make_msg(self.make_header_prefix(SupportedMessage, version=5, stream_id=stream_id), body)
                                   for stream_id, body in messages))
        return buf.getvalue()

    def test_connection_endpoint(self):
        endpoint = DefaultEndPoint('1.2.3.4')
        c = Connection(endpoint)
        self.assertEqual(c.endpoint, endpoint)
        self.assertEqual(c.endpoint.address, endpoint.address)

        c = Connection(host=endpoint)  # kwarg
        self.assertEqual(c.endpoint, endpoint)
        self.assertEqual(c.endpoint.address, endpoint.address)

        c = Connection('10.0.0.1')
        endpoint = DefaultEndPoint('10.0.0.1')
        self.assertEqual(c.endpoint, endpoint)
        self.assertEqual(c.endpoint.address, endpoint.address)

    def test_bad_protocol_version(self, *args):
        c = self.make_connection()
        c._requests = Mock()
        c.defunct = Mock()

        # read in a SupportedMessage response
        header = self.make_header_prefix(SupportedMessage, version=0x7f)
        options = self.make_options_body()
        message = self.make_msg(header, options)
        c._iobuf._io_buffer = BytesIO()
        c._iobuf.write(message)
        c.process_io_buffer()

        # make sure it errored correctly
        c.defunct.assert_called_once_with(ANY)
        args, kwargs = c.defunct.call_args
        self.assertIsInstance(args[0], ProtocolError)

    def test_negative_body_length(self, *args):
        c = self.make_connection()
        c._requests = Mock()
        c.defunct = Mock()

        # read in a SupportedMessage response
        header = self.make_header_prefix(SupportedMessage)
        message = header + int32_pack(-13)
        c._iobuf._io_buffer = BytesIO()
        c._iobuf.write(message)
        c.process_io_buffer()

        # make sure it errored correctly
        c.defunct.assert_called_once_with(ANY)
        args, kwargs = c.defunct.call_args
        self.assertIsInstance(args[0], ProtocolError)

    def test_read_ending_inside_segment(self):
        self._check_read_ending_inside_segment(segment_codec_no_compression)

    @unittest.skipUnless(segment_codec_lz4, 'lz4 not installed')
    def test_read_ending_inside_segment_with_compression(self):
        self._check_read_ending_inside_segment(segment_codec_lz4)

    def _check_read_ending_inside_segment(self, codec):
        # with compression, b'b' * 50 compresses while b'body' is sent uncompressed
        for body in (b'b' * 50, b'body'):
            segment = self.make_segment(codec, (1, body))
            for split in range(1, len(segment)):
                with self.subTest(body=body, split=split):
                    c, received = self.make_checksumming_connection(codec)
                    c._iobuf.write(segment[:split])
                    c.process_io_buffer()
                    self.assertEqual(received, [])

                    c._iobuf.write(segment[split:])
                    c.process_io_buffer()
                    c.defunct.assert_not_called()
                    self.assertEqual(received, [(1, body)])

    def test_complete_segment_processed_before_rest_of_next(self):
        codec = segment_codec_no_compression
        first = self.make_segment(codec, (1, b'a'), (2, b'b'))
        second = self.make_segment(codec, (3, b'c'))
        c, received = self.make_checksumming_connection(codec)

        c._iobuf.write(first + second[:10])
        c.process_io_buffer()
        self.assertEqual(received, [(1, b'a'), (2, b'b')])

        c._iobuf.write(second[10:])
        c.process_io_buffer()
        self.assertEqual(received, [(1, b'a'), (2, b'b'), (3, b'c')])

    def test_segment_read_after_ready_message(self):
        ready = self.make_msg(self.make_header_prefix(ReadyMessage, version=5), b'')
        data = ready + self.make_segment(segment_codec_no_compression, (1, self.make_options_body()))

        # include len(data) to also cover everything arriving in a single read
        for split in range(1, len(data) + 1):
            with self.subTest(split=split):
                c = self.make_connection()
                c.protocol_version = 5
                c._compressor = None  # normally set when handling OPTIONS
                c.defunct = Mock()
                callback = Mock()
                c._requests = {0: (c._handle_startup_response, ProtocolHandler.decode_message, None),
                               1: (callback, ProtocolHandler.decode_message, None)}
                for part in (data[:split], data[split:]):
                    c._iobuf.write(part)
                    c.process_io_buffer()

                c.defunct.assert_not_called()
                callback.assert_called_once()
                self.assertIsInstance(callback.call_args[0][0], SupportedMessage)

    def test_message_in_several_segments(self):
        message = self.make_msg(self.make_header_prefix(SupportedMessage, version=5, stream_id=1), b'body')
        codec = segment_codec_no_compression

        # small part_length values also split the frame header across segments
        for part_length in range(1, len(message)):
            with self.subTest(part_length=part_length):
                c, received = self.make_checksumming_connection(codec)
                for i in range(0, len(message), part_length):
                    self.assertEqual(received, [])
                    codec._encode_segment(c._iobuf, message[i:i + part_length], False)
                    c.process_io_buffer()
                c.defunct.assert_not_called()
                self.assertEqual(received, [(1, b'body')])

    def test_self_contained_segment_inside_message(self):
        codec = segment_codec_no_compression
        first_body = b'a' * 100
        first = self.make_msg(self.make_header_prefix(SupportedMessage, version=5, stream_id=1), first_body)

        # test interleaved payloads both shorter and longer than the outer message
        for second_body in (b'b', b'b' * 200):
            # split the outer message both inside and after its frame header
            for part_length in (5, 50):
                with self.subTest(second_length=len(second_body), part_length=part_length):
                    c, received = self.make_checksumming_connection(codec)
                    codec._encode_segment(c._iobuf, first[:part_length], False)
                    c._iobuf.write(self.make_segment(codec, (2, second_body)))
                    c.process_io_buffer()
                    self.assertEqual(received, [(2, second_body)])

                    codec._encode_segment(c._iobuf, first[part_length:], False)
                    c.process_io_buffer()
                    c.defunct.assert_not_called()
                    self.assertEqual(received, [(2, second_body), (1, first_body)])

    def test_empty_first_part_of_message(self):
        codec = segment_codec_no_compression
        message = self.make_msg(self.make_header_prefix(SupportedMessage, version=5, stream_id=1), b'body')
        c, received = self.make_checksumming_connection(codec)

        for part in (b'', message):
            codec._encode_segment(c._iobuf, part, False)
            c.process_io_buffer()

        c.defunct.assert_not_called()
        self.assertEqual(received, [(1, b'body')])

    def test_incomplete_message_in_self_contained_segment(self):
        codec = segment_codec_no_compression
        first = self.make_msg(self.make_header_prefix(SupportedMessage, version=5, stream_id=1), b'one')
        second = self.make_msg(self.make_header_prefix(SupportedMessage, version=5, stream_id=2), b'two')
        c, received = self.make_checksumming_connection(codec)

        codec._encode_segment(c._iobuf, first + second[:9], True)
        c.process_io_buffer()

        self.assertEqual(received, [(1, b'one')])
        self.assertIsInstance(c.defunct.call_args[0][0], ProtocolError)

    def make_data(self, version, *messages):
        if version == 5:
            return b''.join(self.make_segment(segment_codec_no_compression, message) for message in messages)
        return b''.join(self.make_msg(self.make_header_prefix(SupportedMessage, version=version, stream_id=stream_id), body)
                        for stream_id, body in messages)

    def make_closable_connection(self, version):
        c = self.make_connection()
        c.close = Mock()
        if version == 5:
            c._enable_checksumming()
        return c

    def test_nothing_processed_once_defunct(self):
        for version in (4, 5):
            with self.subTest(version=version):
                c = self.make_closable_connection(version)
                received = []

                def process_msg(frame, body):
                    received.append(frame.stream)
                    c.defunct(ProtocolError())

                c.process_msg = process_msg
                for messages in ([(1, b'a'), (2, b'b')], [(3, b'c')]):
                    c._iobuf.write(self.make_data(version, *messages))
                    c.process_io_buffer()
                self.assertEqual(received, [1])

    def test_messages_processed_once_when_next_segment_is_corrupted(self):
        c = self.make_closable_connection(5)
        received = []
        c.process_msg = lambda frame, body: received.append(frame.stream)

        corrupted = bytearray(self.make_data(5, (2, b'b')))
        corrupted[-1] ^= 1
        c._iobuf.write(self.make_data(5, (1, b'a')) + corrupted)
        c.process_io_buffer()
        self.assertIsInstance(c.last_error, CrcMismatchException)

        # a reactor may read again before closing the connection
        c._iobuf.write(self.make_data(5, (3, b'c')))
        c.process_io_buffer()
        self.assertEqual(received, [1])

    def test_messages_before_corrupted_segment_are_discarded(self):
        codec = segment_codec_no_compression
        c, received = self.make_checksumming_connection(codec)
        corrupted = bytearray(self.make_segment(codec, (2, b'b')))
        corrupted[-1] ^= 1

        c._iobuf.write(self.make_segment(codec, (1, b'a')) + corrupted)
        for _ in range(2):
            c.process_io_buffer()
            self.assertIsInstance(c.defunct.call_args[0][0], CrcMismatchException)
            self.assertEqual(received, [(1, b'a')])

    def test_decoding_error_log_has_no_other_message(self):
        for version in (4, 5):
            with self.subTest(version=version):
                c = self.make_closable_connection(version)
                decoder = Mock(side_effect=[Mock(spec=SupportedMessage), ValueError('decoding failed')])
                c._requests = {stream_id: (Mock(), decoder, None) for stream_id in (1, 2, 3)}

                c._iobuf.write(self.make_data(version, (1, b'first'), (2, b'second'), (3, b'third')))
                with self.assertLogs('cassandra.connection', 'ERROR') as logs:
                    c.process_io_buffer()

                output = ''.join(logs.output)
                self.assertIn('stream(2)', output)
                self.assertIn('decoding failed', output)
                # body is not logged when checksumming is enabled
                self.assertEqual('second' in output, version == 4)
                self.assertNotIn('first', output)
                self.assertNotIn('third', output)

    def test_segments_read_in_chunks(self):
        self._check_segments_read_in_chunks(segment_codec_no_compression)

    @unittest.skipUnless(segment_codec_lz4, 'lz4 not installed')
    def test_segments_read_in_chunks_with_compression(self):
        self._check_segments_read_in_chunks(segment_codec_lz4)

    def _check_segments_read_in_chunks(self, codec):
        large_body = b''.join(uint32_pack(i) for i in range(Segment.MAX_PAYLOAD_LENGTH // 2))
        messages = [(1, b'a' * 100), (2, b''), (3, large_body), (4, b'd'), (5, b'e' * 5000)]
        data = (self.make_segment(codec, *messages[:2]) + self.make_segment(codec, messages[2]) +
                self.make_segment(codec, *messages[3:]))

        for chunk_size in (1000, 4096, len(data)):
            with self.subTest(chunk_size=chunk_size):
                c, received = self.make_checksumming_connection(codec)
                for i in range(0, len(data), chunk_size):
                    c._iobuf.write(data[i:i + chunk_size])
                    c.process_io_buffer()
                c.defunct.assert_not_called()
                self.assertEqual(received, messages)
                self.assertEqual(c._iobuf.getvalue(), b'')

    def test_unsupported_cql_version(self, *args):
        c = self.make_connection()
        c._requests = {0: (c._handle_options_response, ProtocolHandler.decode_message, [])}
        c.defunct = Mock()
        c.cql_version = "3.0.3"

        options_buf = BytesIO()
        write_stringmultimap(options_buf, {
            'CQL_VERSION': ['7.8.9'],
            'COMPRESSION': []
        })
        options = options_buf.getvalue()

        c.process_msg(_Frame(version=4, flags=0, stream=0, opcode=SupportedMessage.opcode, body_offset=9, end_pos=9 + len(options)), options)

        # make sure it errored correctly
        c.defunct.assert_called_once_with(ANY)
        args, kwargs = c.defunct.call_args
        self.assertIsInstance(args[0], ProtocolError)

    def test_prefer_lz4_compression(self, *args):
        c = self.make_connection()
        c._requests = {0: (c._handle_options_response, ProtocolHandler.decode_message, [])}
        c.defunct = Mock()
        c.cql_version = "3.0.3"

        locally_supported_compressions.pop('lz4', None)
        locally_supported_compressions.pop('snappy', None)
        locally_supported_compressions['lz4'] = ('lz4compress', 'lz4decompress')
        locally_supported_compressions['snappy'] = ('snappycompress', 'snappydecompress')

        # read in a SupportedMessage response
        options_buf = BytesIO()
        write_stringmultimap(options_buf, {
            'CQL_VERSION': ['3.0.3'],
            'COMPRESSION': ['snappy', 'lz4']
        })
        options = options_buf.getvalue()

        c.process_msg(_Frame(version=4, flags=0, stream=0, opcode=SupportedMessage.opcode, body_offset=9, end_pos=9 + len(options)), options)

        self.assertEqual(c.decompressor, locally_supported_compressions['lz4'][1])

    def test_requested_compression_not_available(self, *args):
        c = self.make_connection()
        c._requests = {0: (c._handle_options_response, ProtocolHandler.decode_message, [])}
        c.defunct = Mock()
        # request lz4 compression
        c.compression = "lz4"

        locally_supported_compressions.pop('lz4', None)
        locally_supported_compressions.pop('snappy', None)
        locally_supported_compressions['lz4'] = ('lz4compress', 'lz4decompress')
        locally_supported_compressions['snappy'] = ('snappycompress', 'snappydecompress')

        # the server only supports snappy
        options_buf = BytesIO()
        write_stringmultimap(options_buf, {
            'CQL_VERSION': ['3.0.3'],
            'COMPRESSION': ['snappy']
        })
        options = options_buf.getvalue()

        c.process_msg(_Frame(version=4, flags=0, stream=0, opcode=SupportedMessage.opcode, body_offset=9, end_pos=9 + len(options)), options)

        # make sure it errored correctly
        c.defunct.assert_called_once_with(ANY)
        args, kwargs = c.defunct.call_args
        self.assertIsInstance(args[0], ProtocolError)

    def test_use_requested_compression(self, *args):
        c = self.make_connection()
        c._requests = {0: (c._handle_options_response, ProtocolHandler.decode_message, [])}
        c.defunct = Mock()
        # request snappy compression
        c.compression = "snappy"

        locally_supported_compressions.pop('lz4', None)
        locally_supported_compressions.pop('snappy', None)
        locally_supported_compressions['lz4'] = ('lz4compress', 'lz4decompress')
        locally_supported_compressions['snappy'] = ('snappycompress', 'snappydecompress')

        # the server only supports snappy
        options_buf = BytesIO()
        write_stringmultimap(options_buf, {
            'CQL_VERSION': ['3.0.3'],
            'COMPRESSION': ['snappy', 'lz4']
        })
        options = options_buf.getvalue()

        c.process_msg(_Frame(version=4, flags=0, stream=0, opcode=SupportedMessage.opcode, body_offset=9, end_pos=9 + len(options)), options)

        self.assertEqual(c.decompressor, locally_supported_compressions['snappy'][1])

    def test_disable_compression(self, *args):
        c = self.make_connection()
        c._requests = {0: (c._handle_options_response, ProtocolHandler.decode_message)}
        c.defunct = Mock()
        # disable compression
        c.compression = False

        locally_supported_compressions.pop('lz4', None)
        locally_supported_compressions.pop('snappy', None)
        locally_supported_compressions['lz4'] = ('lz4compress', 'lz4decompress')
        locally_supported_compressions['snappy'] = ('snappycompress', 'snappydecompress')

        # read in a SupportedMessage response
        header = self.make_header_prefix(SupportedMessage)

        # the server only supports snappy
        options_buf = BytesIO()
        write_stringmultimap(options_buf, {
            'CQL_VERSION': ['3.0.3'],
            'COMPRESSION': ['snappy', 'lz4']
        })
        options = options_buf.getvalue()

        message = self.make_msg(header, options)
        c.process_msg(message, len(message) - 8)

        self.assertEqual(c.decompressor, None)

    def test_not_implemented(self):
        """
        Ensure the following methods throw NIE's. If not, come back and test them.
        """
        c = self.make_connection()
        self.assertRaises(NotImplementedError, c.close)

    def test_set_keyspace_blocking(self):
        c = self.make_connection()

        self.assertEqual(c.keyspace, None)
        c.set_keyspace_blocking(None)
        self.assertEqual(c.keyspace, None)

        c.keyspace = 'ks'
        c.set_keyspace_blocking('ks')
        self.assertEqual(c.keyspace, 'ks')

    def test_set_connection_class(self):
        cluster = Cluster(connection_class='test')
        self.assertEqual('test', cluster.connection_class)


@patch('cassandra.connection.ConnectionHeartbeat._raise_if_stopped')
class ConnectionHeartbeatTest(unittest.TestCase):

    @staticmethod
    def make_get_holders(len):
        holders = []
        for _ in range(len):
            holder = Mock()
            holder.get_connections = Mock(return_value=[])
            holders.append(holder)
        get_holders = Mock(return_value=holders)
        return get_holders

    def run_heartbeat(self, get_holders_fun, count=2, interval=0.05, timeout=0.05):
        ch = ConnectionHeartbeat(interval, get_holders_fun, timeout=timeout)
        # wait until the thread is started
        wait_until(lambda: get_holders_fun.call_count > 0, 0.01, 100)
        time.sleep(interval * (count-1))
        ch.stop()
        self.assertTrue(get_holders_fun.call_count)

    def test_empty_connections(self, *args):
        count = 3
        get_holders = self.make_get_holders(1)

        self.run_heartbeat(get_holders, count)

        self.assertGreaterEqual(get_holders.call_count, count-1)
        self.assertLessEqual(get_holders.call_count, count)
        holder = get_holders.return_value[0]
        holder.get_connections.assert_has_calls([call()] * get_holders.call_count)

    def test_idle_non_idle(self, *args):
        request_id = 999

        # connection.send_msg(OptionsMessage(), connection.get_request_id(), self._options_callback)
        def send_msg(msg, req_id, msg_callback):
            msg_callback(SupportedMessage([], {}))

        idle_connection = Mock(spec=Connection, host='localhost',
                               max_request_id=127,
                               lock=Lock(),
                               in_flight=0, is_idle=True,
                               is_defunct=False, is_closed=False,
                               get_request_id=lambda: request_id,
                               send_msg=Mock(side_effect=send_msg))
        non_idle_connection = Mock(spec=Connection, in_flight=0, is_idle=False, is_defunct=False, is_closed=False)

        get_holders = self.make_get_holders(1)
        holder = get_holders.return_value[0]
        holder.get_connections.return_value.append(idle_connection)
        holder.get_connections.return_value.append(non_idle_connection)

        self.run_heartbeat(get_holders)

        holder.get_connections.assert_has_calls([call()] * get_holders.call_count)
        self.assertEqual(idle_connection.in_flight, 0)
        self.assertEqual(non_idle_connection.in_flight, 0)

        idle_connection.send_msg.assert_has_calls([call(ANY, request_id, ANY)] * get_holders.call_count)
        self.assertEqual(non_idle_connection.send_msg.call_count, 0)

    def test_closed_defunct(self, *args):
        get_holders = self.make_get_holders(1)
        closed_connection = Mock(spec=Connection, in_flight=0, is_idle=False, is_defunct=False, is_closed=True)
        defunct_connection = Mock(spec=Connection, in_flight=0, is_idle=False, is_defunct=True, is_closed=False)
        holder = get_holders.return_value[0]
        holder.get_connections.return_value.append(closed_connection)
        holder.get_connections.return_value.append(defunct_connection)

        self.run_heartbeat(get_holders)

        holder.get_connections.assert_has_calls([call()] * get_holders.call_count)
        self.assertEqual(closed_connection.in_flight, 0)
        self.assertEqual(defunct_connection.in_flight, 0)
        self.assertEqual(closed_connection.send_msg.call_count, 0)
        self.assertEqual(defunct_connection.send_msg.call_count, 0)

    def test_no_req_ids(self, *args):
        in_flight = 3

        get_holders = self.make_get_holders(1)
        max_connection = Mock(spec=Connection, host='localhost',
                              lock=Lock(),
                              max_request_id=in_flight - 1, in_flight=in_flight,
                              is_idle=True, is_defunct=False, is_closed=False)
        holder = get_holders.return_value[0]
        holder.get_connections.return_value.append(max_connection)

        self.run_heartbeat(get_holders)

        holder.get_connections.assert_has_calls([call()] * get_holders.call_count)
        self.assertEqual(max_connection.in_flight, in_flight)
        self.assertEqual(max_connection.send_msg.call_count, 0)
        self.assertEqual(max_connection.send_msg.call_count, 0)
        max_connection.defunct.assert_has_calls([call(ANY)] * get_holders.call_count)
        holder.return_connection.assert_has_calls(
            [call(max_connection)] * get_holders.call_count)

    def test_unexpected_response(self, *args):
        request_id = 999

        get_holders = self.make_get_holders(1)

        def send_msg(msg, req_id, msg_callback):
            msg_callback(object())

        connection = Mock(spec=Connection, host='localhost',
                          max_request_id=127,
                          lock=Lock(),
                          in_flight=0, is_idle=True,
                          is_defunct=False, is_closed=False,
                          get_request_id=lambda: request_id,
                          send_msg=Mock(side_effect=send_msg))
        holder = get_holders.return_value[0]
        holder.get_connections.return_value.append(connection)

        self.run_heartbeat(get_holders)

        self.assertEqual(connection.in_flight, get_holders.call_count)
        connection.send_msg.assert_has_calls([call(ANY, request_id, ANY)] * get_holders.call_count)
        connection.defunct.assert_has_calls([call(ANY)] * get_holders.call_count)
        exc = connection.defunct.call_args_list[0][0][0]
        self.assertIsInstance(exc, ConnectionException)
        self.assertRegex(exc.args[0], r'^Received unexpected response to OptionsMessage.*')
        holder.return_connection.assert_has_calls(
            [call(connection)] * get_holders.call_count)

    def test_timeout(self, *args):
        request_id = 999

        get_holders = self.make_get_holders(1)

        def send_msg(msg, req_id, msg_callback):
            pass

        # we used endpoint=X here because it's a mock and we need connection.endpoint to be set
        connection = Mock(spec=Connection, endpoint=DefaultEndPoint('localhost'),
                          max_request_id=127,
                          lock=Lock(),
                          in_flight=0, is_idle=True,
                          is_defunct=False, is_closed=False,
                          get_request_id=lambda: request_id,
                          send_msg=Mock(side_effect=send_msg))
        holder = get_holders.return_value[0]
        holder.get_connections.return_value.append(connection)

        self.run_heartbeat(get_holders)

        self.assertEqual(connection.in_flight, get_holders.call_count)
        connection.send_msg.assert_has_calls([call(ANY, request_id, ANY)] * get_holders.call_count)
        connection.defunct.assert_has_calls([call(ANY)] * get_holders.call_count)
        exc = connection.defunct.call_args_list[0][0][0]
        self.assertIsInstance(exc, OperationTimedOut)
        self.assertEqual(exc.errors, 'Connection heartbeat timeout after 0.05 seconds')
        self.assertEqual(exc.last_host, DefaultEndPoint('localhost'))
        holder.return_connection.assert_has_calls(
            [call(connection)] * get_holders.call_count)


class TimerTest(unittest.TestCase):

    def test_timer_collision(self):
        # simple test demonstrating #466
        # same timeout, comparison will defer to the Timer object itself
        t1 = Timer(0, lambda: None)
        t2 = Timer(0, lambda: None)
        t2.end = t1.end

        tm = TimerManager()
        tm.add_timer(t1)
        tm.add_timer(t2)
        # Prior to #466: "TypeError: unorderable types: Timer() < Timer()"
        tm.service_timeouts()

    def test_canceled_timer_releases_callback(self):
        callback = Mock()
        callback_ref = weakref.ref(callback)
        timer = Timer(10, callback)
        tm = TimerManager()
        tm.add_timer(timer)

        timer.cancel()
        del callback
        self.assertIsNone(callback_ref())
        self.assertIsNone(tm.service_timeouts())


class DefaultEndPointTest(unittest.TestCase):

    def test_default_endpoint_properties(self):
        endpoint = DefaultEndPoint('10.0.0.1')
        self.assertEqual(endpoint.address, '10.0.0.1')
        self.assertEqual(endpoint.port, 9042)
        self.assertEqual(str(endpoint), '10.0.0.1:9042')

        endpoint = DefaultEndPoint('10.0.0.1', 8888)
        self.assertEqual(endpoint.address, '10.0.0.1')
        self.assertEqual(endpoint.port, 8888)
        self.assertEqual(str(endpoint), '10.0.0.1:8888')

    def test_endpoint_equality(self):
        self.assertEqual(
            DefaultEndPoint('10.0.0.1'),
            DefaultEndPoint('10.0.0.1')
        )

        self.assertEqual(
            DefaultEndPoint('10.0.0.1'),
            DefaultEndPoint('10.0.0.1', 9042)
        )

        self.assertNotEqual(
            DefaultEndPoint('10.0.0.1'),
            DefaultEndPoint('10.0.0.2')
        )

        self.assertNotEqual(
            DefaultEndPoint('10.0.0.1'),
            DefaultEndPoint('10.0.0.1', 0000)
        )

    def test_endpoint_resolve(self):
        self.assertEqual(
            DefaultEndPoint('10.0.0.1').resolve(),
            ('10.0.0.1', 9042)
        )

        self.assertEqual(
            DefaultEndPoint('10.0.0.1', 3232).resolve(),
            ('10.0.0.1', 3232)
        )
