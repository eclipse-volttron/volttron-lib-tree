# -*- coding: utf-8 -*- {{{
# ===----------------------------------------------------------------------===
#
#                 Installable Component of Eclipse VOLTTRON
#
# ===----------------------------------------------------------------------===
#
# Copyright 2022 Battelle Memorial Institute
#
# Licensed under the Apache License, Version 2.0 (the "License"); you may not
# use this file except in compliance with the License. You may obtain a copy
# of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
# WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
# License for the specific language governing permissions and limitations
# under the License.
#
# ===----------------------------------------------------------------------===
# }}}

import json
import logging
import re

from collections import defaultdict
from datetime import datetime, timedelta
from enum import Enum
from importlib.metadata import distribution, PackageNotFoundError
from os.path import normpath
from pydantic import BaseModel
from typing import Any, Union, Iterable
from treelib import Tree, Node
from treelib.exceptions import DuplicatedNodeIdError, NodeIDAbsentError

try:
    distribution('volttron-core')
    CONFIGURATION_STORE = 'platform.config_store'
except PackageNotFoundError:
    CONFIGURATION_STORE = 'config.store'

_log = logging.getLogger(__name__)


class TopicNode(Node):
    def __init__(self, tag=None, identifier=None, expanded=True, data=None, segment_type='TOPIC_SEGMENT', topic=''):
        super(TopicNode, self).__init__(tag, identifier, expanded, data)
        self.data: dict[str, Any] = data if data else {}
        self.data['segment_type'] = segment_type
        self.data['topic'] = topic

    @property
    def segment_type(self):
        return self.data['segment_type']

    @property
    def topic(self):
        return self.data['topic']

    def is_segment(self):
        return True if self.segment_type == 'TOPIC_SEGMENT' else False


class TopicTree(Tree):
    def __init__(self, topic_list=None, root_name='root', node_class=None, *args, **kwargs):
        node_class = node_class if node_class else TopicNode
        super(TopicTree, self).__init__(node_class=node_class, *args, **kwargs)
        if topic_list:
            self._from_topic_list(topic_list, root_name)
        else:
            self.create_node(root_name, root_name).data['segment_type'] = 'TOPIC_ROOT'

    def _from_topic_list(self, topic_list, root_name):
        tops = [t.split('/') for t in topic_list]
        if all([top[0] == root_name for top in tops]):
            [top.pop(0) for top in tops]
        self.create_node(root_name, root_name).data['segment_type'] = 'TOPIC_ROOT'
        for top in tops:
            parent = root_name
            for segment in top:
                nid = '/'.join([parent, segment])
                try:
                    self.create_node(segment, nid, parent=parent)
                except DuplicatedNodeIdError:
                    pass
                parent = nid

    def add_node(self, node, parent=None):
        super(TopicTree, self).add_node(node, parent)
        node.data['topic'] = node.identifier[(len(self.root) + 1):]
        return node

    # TODO: Should this actually be get_child_topics() where topics or routes are returned with wildcards?
    def get_children_dict(self, sub_root_node_id: Union[list, str], include_root: bool = True,
                          prefix: str = '', replace_topic: str = None) -> dict:
        sub_root_node_id = sub_root_node_id if type(sub_root_node_id) is list else [sub_root_node_id]
        level_dict = defaultdict(set)
        for r_id in sub_root_node_id:
            for d in self.children(r_id):
                try:
                    if replace_topic:
                        if include_root:
                            level_dict[d.tag].add('/'.join([self.root, replace_topic, d.tag]))
                        else:
                            level_dict[d.tag].add('/'.join([replace_topic, d.tag]))
                    else:
                        if include_root:
                            level_dict[d.tag].add(d.identifier)
                        else:
                            level_dict[d.tag].add(d.identifier.split('/', 1)[1])
                except NodeIDAbsentError:
                    return {}
        ret_dict = {}
        for k, s in level_dict.items():
            if len(s) > 1:
                ret_dict[k] = sorted([normpath('/'.join([prefix, v])) for v in s])
            else:
                ret_dict[k] = normpath('/'.join([prefix, s.pop()]))
        return ret_dict

    WILDCARD = '-'

    def _pattern_nids(self, topic_pattern: str) -> list[str]:
        """The identifiers of the nodes ``topic_pattern`` names, resolved segment by segment from its first segment:
        a ``-`` segment stands for any one child, any other segment for the child of that name. A branch without the
        next segment is dropped, so only complete matches remain."""
        segments = [segment for segment in topic_pattern.strip('/').split('/') if segment]
        if not segments or not self.contains(segments[0]):
            return []
        nids = [segments[0]]
        for segment in segments[1:]:
            if segment == self.WILDCARD:
                nids = [child.identifier for nid in nids for child in self.children(nid)]
            else:
                nids = [f'{nid}/{segment}' for nid in nids if self.contains(f'{nid}/{segment}')]
            if not nids:
                break
        return nids

    def _rooted(self, topic) -> str:
        """``topic`` as a node identifier: beneath the root, whether or not it already names the root."""
        topic = str(topic).strip('/')
        return topic if topic == self.root or topic.startswith(f'{self.root}/') else f'{self.root}/{topic}'

    def resolve_query(self, topic_pattern: str | Iterable[str] = '', regex: str = None, exact_matches: Iterable = None,
                      return_leaves=False) -> Iterable:
        """The nodes a query selects (their leaves with ``return_leaves``), filtered by ``regex`` when one is given.

        ``topic_pattern`` is a topic in which ``-`` stands for any one segment; with neither a pattern nor
        ``exact_matches`` it is the root. ``exact_matches`` are topics of nodes: alone they select those nodes, beside
        a pattern they keep only the pattern's matches among them. ``topic_pattern`` may also be several topics (a
        list, tuple or set), which are then exact matches; an empty collection selects nothing. Topics may leave out
        the root."""
        if isinstance(topic_pattern, (list, tuple, set, frozenset)):
            exact_matches = [*(exact_matches or ()), *topic_pattern]
            if not exact_matches:
                return iter(())                     # no topics named: nothing, not the whole tree
            topic_pattern = None
        exact = list(dict.fromkeys(self._rooted(t) for t in exact_matches)) if exact_matches else []
        regex = re.compile(regex) if regex else None

        def leaves_of(nids):
            return list(dict.fromkeys(leaf.identifier for nid in nids for leaf in self.leaves(nid))) if return_leaves else nids

        if exact and not topic_pattern:
            nids = leaves_of([nid for nid in exact if self.contains(nid)])
            return (self.get_node(n) for n in nids if not regex or regex.search(n))
        topic_nids = leaves_of(self._pattern_nids(self._rooted(topic_pattern) if topic_pattern else self.root))
        if exact:
            return (self.get_node(n) for n in topic_nids if n in exact and (not regex or regex.search(n)))
        if topic_nids:
            return (self.get_node(n) for n in topic_nids if not regex or regex.search(n))
        return self.filter_nodes(lambda n: regex.search(n.identifier)) if regex else []

    def prune(self, topic_pattern: str = None, regex: str = None, exact_matches: Iterable = None, *args, **kwargs):
        if topic_pattern:
            pattern = re.compile(topic_pattern.replace('-', '[^/]+') + '(/|$)')
            nids = [n.identifier for n in self.filter_nodes(lambda x: pattern.search(x.identifier))]
        else:
            nids = list(self.expand_tree())
        if regex:
            regex = re.compile(regex)
            nids = [n for n in nids if regex.search(n)]
        if exact_matches:
            nids = [n for n in nids if n in exact_matches]
        pruned = self.__class__(topic_list=nids, root_name=self.root, *args, **kwargs)
        for nid in [n.identifier for n in pruned.all_nodes()]:
            old = self.get_node(nid)
            pruned.update_node(nid, data=old.data)
        return pruned

    def get_matches(self, topic, return_nodes=True):
        pattern = topic.replace('-', '[^/]+') + '$'
        nodes = self.filter_nodes(lambda x: re.match(pattern, x.identifier))
        if return_nodes:
            return list(nodes)
        else:
            return [n.identifier for n in nodes]

    def to_json(self, with_data=False, sort=True, reverse=False):
        """To format the tree in JSON format."""
        def custom_encoder(obj):
            if isinstance(obj, BaseModel):
                return obj.model_dump()
            if isinstance(obj, Enum):
                return obj.value
            if isinstance(obj, timedelta):
                return obj.total_seconds()
            if isinstance(obj, datetime):
                return obj.isoformat()
            return json.JSONEncoder().default(obj)

        return json.dumps(self.to_dict(with_data=with_data, sort=sort, reverse=reverse), default=custom_encoder)
