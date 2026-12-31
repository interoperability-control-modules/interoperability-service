"""Stand-ins for what the in-process matrix does not run: the OpenFMB broker (the MQTT proxy with paho mocked) and
VOLTTRON's pubsub (an in-process bus the agents share)."""
import json
from types import SimpleNamespace
from unittest import mock
from uuid import uuid4

from icm.resources.codecs.openfmb import decode, encode
from protocol_proxy.protocol.mqtt import mqtt_proxy as mqtt_module
from protocol_proxy.protocol.mqtt.mqtt_proxy import MQTTProxy


class OpenFmb:
    """The MQTT proxy with paho mocked: what our side publishes reaches the (mock) broker, and the external party's
    publications are injected the way paho would deliver them."""
    def __init__(self):
        manager_id = uuid4()
        with mock.patch.object(mqtt_module.mqtt, 'Client') as client_class:
            self.client = client_class.return_value
            self.client.publish.return_value = SimpleNamespace(rc=mqtt_module.mqtt.MQTT_ERR_SUCCESS)
            self.proxy = MQTTProxy(proxy_id=uuid4(), token=uuid4(), proxy_name='matrix', manager_address='127.0.0.1', manager_port=1,
                                   manager_id=manager_id, manager_token=uuid4(), host='broker', port=1883)
        self.proxy.send = mock.Mock(return_value=True)
        self.proxy.peers[self.proxy.manager] = mock.Mock()

    def publish_envelope(self, envelope: bytes):
        """A PUBLISH_REMOTE envelope from the manager side: the proxy publishes it to the broker."""
        self.proxy.handle_publish_remote.__wrapped__(self.proxy, SimpleNamespace(sender_id=self.proxy.manager), envelope)

    def publish(self, proto, payload, topic):
        """Our side publishes a profile: returns what the broker got, decoded."""
        self.publish_envelope(json.dumps({'topic': topic, 'payload': encode(proto, payload).hex(), 'encoding': 'hex'}).encode('utf8'))
        return self.broker_got(topic, proto)

    def broker_got(self, topic, proto):
        """The last message the broker received on ``topic``, decoded as ``proto``."""
        for call in reversed(self.client.publish.call_args_list):
            out_topic, out_payload = call.args
            if out_topic == topic:
                return decode(proto, bytes(out_payload))
        return None

    def receive(self, proto, payload, topic):
        """The external party publishes: paho on_message -> PUBLISH_LOCAL to the manager. Returns (decoded, raw payload)."""
        self.proxy.on_message(self.client, None, SimpleNamespace(topic=topic, payload=encode(proto, payload), qos=0, retain=False, mid=1))
        message = self.proxy.send.call_args.args[1]
        local = json.loads(message.payload)
        assert local['topic'] == topic
        return decode(proto, bytes.fromhex(local['payload'])), message.payload


class LocalBus:
    """An in-process stand-in for VOLTTRON's pubsub shared by the agents: prefix subscriptions, synchronous delivery."""
    def __init__(self):
        self.subscriptions = []
        self.published = []

    def subscribe(self, peer=None, prefix=None, callback=None, **kwargs):
        self.subscriptions.append((prefix, callback))
        return mock.Mock()

    def unsubscribe(self, peer=None, prefix=None, callback=None, **kwargs):
        self.subscriptions = [(p, c) for p, c in self.subscriptions if not (p == prefix and c is callback)]

    def publish(self, peer=None, topic=None, headers=None, message=None, **kwargs):
        self.published.append((topic, headers or {}, message))
        for prefix, callback in list(self.subscriptions):
            if topic == prefix or topic.startswith(prefix.rstrip('/') + '/'):
                callback('pubsub', 'matrix', 'bus', topic, headers or {}, message)
        return mock.Mock()

    def reports(self, prefix='resource_bridge/'):
        return [(t, m) for t, h, m in self.published if t.startswith(prefix)]
