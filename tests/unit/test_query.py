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

import pickle
import sys
import types
import unittest
from unittest.mock import patch

import cassandra.query
from cassandra.query import BatchStatement, SimpleStatement, named_tuple_factory


class BatchStatementTest(unittest.TestCase):
    # TODO: this suite could be expanded; for now just adding a test covering a PR

    def test_clear(self):
        keyspace = 'keyspace'
        routing_key = 'routing_key'
        custom_payload = {'key': b'value'}

        ss = SimpleStatement('whatever', keyspace=keyspace, routing_key=routing_key, custom_payload=custom_payload)

        batch = BatchStatement()
        batch.add(ss)

        self.assertTrue(batch._statements_and_parameters)
        self.assertEqual(batch.keyspace, keyspace)
        self.assertEqual(batch.routing_key, routing_key)
        self.assertEqual(batch.custom_payload, custom_payload)

        batch.clear()
        self.assertFalse(batch._statements_and_parameters)
        self.assertIsNone(batch.keyspace)
        self.assertIsNone(batch.routing_key)
        self.assertFalse(batch.custom_payload)

        batch.add(ss)

    def test_clear_empty(self):
        batch = BatchStatement()
        batch.clear()
        self.assertFalse(batch._statements_and_parameters)
        self.assertIsNone(batch.keyspace)
        self.assertIsNone(batch.routing_key)
        self.assertFalse(batch.custom_payload)

        batch.add('something')

    def test_add_all(self):
        batch = BatchStatement()
        statements = ['%s'] * 10
        parameters = [(i,) for i in range(10)]
        batch.add_all(statements, parameters)
        bound_statements = [t[1] for t in batch._statements_and_parameters]
        str_parameters = [str(i) for i in range(10)]
        self.assertEqual(bound_statements, str_parameters)

    def test_len(self):
        for n in 0, 10, 100:
            batch = BatchStatement()
            batch.add_all(statements=['%s'] * n,
                          parameters=[(i,) for i in range(n)])
            self.assertEqual(len(batch), n)


class NamedTupleFactoryTest(unittest.TestCase):

    def test_row_class_is_reused(self):
        first, = named_tuple_factory(['a', 'b c'], [(1, 2)])
        second, = named_tuple_factory(['a', 'b c'], [(3, 4)])
        self.assertIs(type(first), type(second))
        self.assertEqual((first.a, first.b_c, second.a, second.b_c), (1, 2, 3, 4))

        other, = named_tuple_factory(['b c', 'a'], [(5, 6)])
        self.assertEqual((other.b_c, other.a), (5, 6))

    def test_duplicate_and_invalid_column_names(self):
        for names, fields in ((['a', 'a'], ('a', 'a_')), (['b c', 'class'], ('b_c', 'field_1_'))):
            with self.subTest(names=names):
                with self.assertLogs('cassandra.query', 'WARNING'):
                    row, = named_tuple_factory(names, [(1, 2)])
                self.assertEqual((row._fields, row), (fields, (1, 2)))

    def test_row_classes_are_bounded(self):
        maxsize = cassandra.query._row_class.cache_info().maxsize
        for i in range(maxsize + 1):
            cassandra.query._row_class(('a%d' % i,), None)
        self.assertEqual(cassandra.query._row_class.cache_info().currsize, maxsize)

    @unittest.skipIf(cassandra.query.__file__.endswith('.py'), 'rows have the module of the caller only if cassandra.query is compiled')
    def test_rows_of_two_modules(self):
        for name in ('first_module', 'second_module'):
            module = types.ModuleType(name)
            with patch.dict(sys.modules, {name: module}):
                exec('from cassandra.query import named_tuple_factory\n'
                     'row, = named_tuple_factory(["a"], [(1,)])\n'
                     'Row = type(row)', module.__dict__)
                self.assertEqual(module.Row.__module__, name)
                self.assertEqual(pickle.loads(pickle.dumps(module.row)), module.row)
