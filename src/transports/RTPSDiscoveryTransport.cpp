/*
 * Copyright (c) 2025 Li Auto Inc. and its affiliates
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include <cstdint>
#include <thread>
#include <mutex>
#include <utils/RpcLog.h>
#include <utils/RpcReturnCode.hpp>
#include "RTPSDiscoveryTransport.h"

#include "dds/RpcRtpsTransportPubSubTypes.h"

#include <domain/DomainParticipantFactoryInner.hpp>
#include <domain/DomainParticipantImpl.hpp>

#include <pub/Publisher.hpp>
#include "pub/DataWriterImpl.hpp"
#include <pub/DataWriterListenerInner.hpp>

#include <sub/Subscriber.hpp>
#include <sub/DataReaderImpl.hpp>
#include <sub/DataReaderListenerInner.hpp>

namespace vbs {
namespace rpc {
namespace transport {

class RTPSDiscoveryTransportManager {
 public:
    RTPSDiscoveryTransportManager() : m_participant(nullptr) {}

    ~RTPSDiscoveryTransportManager() {}

    int32_t run(uint8_t id) {
        vbs::DomainParticipantQosInner pqos = vbs::PARTICIPANT_QOS_DEFAULT;
        pqos.wire_protocol().builtin.discovery_config.discoveryProtocol =
            ::evbs::ertps::rtps::DiscoveryProtocol::SIMPLE;

        m_participant = ::vbs::DomainParticipantFactoryInner::get_instance()->create_participant(id, pqos);
        if (m_participant == nullptr) {
            RpcLogError(RPC_DISCOVERY, ReturnMessage::RTPS_ERROR, "create participant fail");
            return ReturnMessage::RTPS_ERROR;
        }

        vbs::TypeSupport type(new RpcRtpsMessagePubSubType());

        type.register_type(m_participant);

        m_type_name = type.get_type_name();

        return ReturnMessage::OK;
    }

    void stop() { ::vbs::DomainParticipantFactoryInner::get_instance()->delete_participant(m_participant); }

 public:
    std::string m_type_name;
    DomainParticipantImpl* m_participant;
};

class RTPSDiscoverySenderListener : public ::vbs::DataWriterListenerInner {
 public:
    RTPSDiscoverySenderListener(RTPSDiscoveryTransport* rtps_transport)
        : m_matched(false), m_rtps_transport(rtps_transport) {}

    virtual ~RTPSDiscoverySenderListener() {}

    void on_publication_matched(vbs::DataWriterImpl* writer,
                                const ::evbs::edds::dds::PublicationMatchedStatus& info) override {
        (void)writer;
        if (info.current_count_change == 1) {
            RpcLogInfo(RPC_DISCOVERY, "reader matched");
            m_matched = true;
        } else if (info.current_count_change == -1) {
            RpcLogInfo(RPC_DISCOVERY, "reader unmatched!");
            m_matched = false;
        } else {
            RpcLogError(RPC_DISCOVERY, ReturnMessage::RTPS_ERROR,
                        "current_count_change " << info.current_count_change << " is invalid");
        }
    }

    bool is_matched() { return m_matched; }

 public:
    bool m_matched;
    RTPSDiscoveryTransport* m_rtps_transport;
};

class RTPSDiscoverySender {
 public:
    RTPSDiscoverySender(RTPSDiscoveryTransport* rtps_transport, RTPSDiscoveryTransportManager* manager)
        : m_topic(nullptr),
          m_publisher(nullptr),
          m_writer(nullptr),
          m_participant(manager->m_participant),
          m_listener(rtps_transport) {}

    ~RTPSDiscoverySender() {}

    int32_t run(const std::string& topic_name, const std::string& type_name) {
        vbsutil::xmlparser::TopicQos tqos = ::vbsutil::xmlparser::getDefaultTopicQos();

        m_topic = m_participant->create_topic(topic_name, type_name, tqos);
        if (m_topic == nullptr) {
            RpcLogError(RPC_DISCOVERY, ReturnMessage::RTPS_ERROR, "create topic fail:" << topic_name);
            return ReturnMessage::RTPS_ERROR;
        }

        vbsutil::xmlparser::PublisherQos pubqos = ::vbsutil::xmlparser::getDefaultPublisherQos();

        m_publisher = m_participant->create_publisher(pubqos, nullptr);
        if (m_publisher == nullptr) {
            RpcLogError(RPC_DISCOVERY, ReturnMessage::RTPS_ERROR, "create publisher fail");
            return ReturnMessage::RTPS_ERROR;
        }

        vbsutil::xmlparser::DataWriterQos wqos = ::vbsutil::xmlparser::getDefaultDataWriteQos();
        wqos.reliability().kind = ::evbs::edds::dds::RELIABLE_RELIABILITY_QOS;
        wqos.durability().kind = ::evbs::edds::dds::TRANSIENT_LOCAL_DURABILITY_QOS;
        wqos.history().kind = ::evbs::edds::dds::KEEP_ALL_HISTORY_QOS;

        m_writer = m_publisher->create_datawriter(m_topic, wqos, &m_listener);
        if (m_writer == nullptr) {
            RpcLogError(RPC_DISCOVERY, ReturnMessage::RTPS_ERROR, "create datawriter fail");
            return ReturnMessage::RTPS_ERROR;
        }

        return ReturnMessage::OK;
    }

    void stop() {
        if (m_writer != nullptr) {
            m_publisher->delete_datawriter(m_writer);
        }
        if (m_publisher != nullptr) {
            m_participant->delete_publisher(m_publisher);
        }
        if (m_topic != nullptr) {
            m_participant->delete_topic(m_topic);
        }
    }

    int32_t send(void* data, size_t dataLength) {
        bool ret = false;
        RpcRtpsMessage msg;

        if (m_writer == nullptr) {
            return ReturnMessage::SEND_FAILED;  // avoid send error handle!
        }

        msg.message(std::string(static_cast<const char*>(data), dataLength));

        ret = m_writer->write(&msg);
        if (ret != true) {
            RpcLogError(RPC_DISCOVERY, ReturnMessage::RTPS_ERROR, "writer send message fail");
            return ReturnMessage::RTPS_ERROR;
        }

        return ReturnMessage::OK;
    }

    int32_t send(void* data, size_t dataLength, const std::string& guid) {
        bool ret = false;
        RpcRtpsMessage msg;
        ::evbs::ertps::rtps::GUID_t GUID;

        GUID = get_GUID(guid);

        if (m_writer == nullptr) {
            return ReturnMessage::SEND_FAILED;  // avoid send error handle!
        }

        msg.message(std::string(static_cast<const char*>(data), dataLength));

        RpcLogInfo(RPC_DISCOVERY, "send to GUID: " << GUID << "reply message size: " << msg.message().size());

        ret = m_writer->write(&msg);
        if (ret != true) {
            RpcLogError(RPC_DISCOVERY, ReturnMessage::RTPS_ERROR, "writer send message fail");
            return ReturnMessage::RTPS_ERROR;
        }

        return ReturnMessage::OK;
    }

    bool is_available() { return m_listener.is_matched(); }

 private:
    ::evbs::ertps::rtps::GUID_t get_GUID(const std::string& guid) {
        ::evbs::ertps::rtps::GUID_t GUID;
        memcpy(GUID.guidPrefix.value, guid.data(), 12);
        memcpy(GUID.entityId.value, guid.data() + 12, 4);
        return GUID;
    }

 public:
    TopicImpl* m_topic;
    Publisher* m_publisher;
    DataWriterImpl* m_writer;
    DomainParticipantImpl* m_participant;
    RTPSDiscoverySenderListener m_listener;
};

class RTPSDiscoveryReceiverListener : public ::vbs::DataReaderListenerInner {
 public:
    RTPSDiscoveryReceiverListener(RTPSDiscoveryTransport* rtps_transport)
        : m_matched(false), m_rtps_transport(rtps_transport) {}

    virtual ~RTPSDiscoveryReceiverListener() {}

    void on_data_available(::vbs::DataReaderImpl* reader) override {
        char* buffer = nullptr;
        uint32_t length = 0;
        std::string guid;
        ::vbs::SampleInfoInner info;

        if (reader->take_next_sample(&m_message, &info) == ReturnCode_t::RETCODE_OK) {
            if (info.instance_state == vbs::ALIVE_INSTANCE_STATE) {
                buffer = const_cast<char*>(m_message.message().c_str());
                length = m_message.message().size();

                RpcLogInfo(RPC_DISCOVERY, "recv message size: " << length);

                AddressInfo address_info;
                address_info.type = TransportType::RTPS;
                address_info.address = get_guid(info.sample_identity.writer_guid());

                m_rtps_transport->m_cb(buffer, length, std::move(address_info));
            }
        }
    }

    void on_subscription_matched(::vbs::DataReaderImpl* reader,
                                 const ::evbs::edds::dds::SubscriptionMatchedStatus& info) override {
        (void)reader;
        if (info.current_count_change == 1) {
            RpcLogInfo(RPC_DISCOVERY, "writer matched!");
            m_matched = true;
        } else if (info.current_count_change == -1) {
            RpcLogInfo(RPC_DISCOVERY, "writer unmatched!");
            m_matched = false;
        } else {
            RpcLogError(RPC_DISCOVERY, ReturnMessage::RTPS_ERROR,
                        "current_count_change " << info.current_count_change << " is invalid");
        }
    }

    bool is_matched() { return m_matched; }

 private:
    std::string get_guid(const ::evbs::ertps::rtps::GUID_t& value) {
        char guid[16];
        (void)memcpy(&guid, value.guidPrefix.value, 12U);
        (void)memcpy(&guid[12], value.entityId.value, 4U);
        std::string guid_key(guid, 16U);
        return guid_key;
    }

 public:
    bool m_matched;
    RTPSDiscoveryTransport* m_rtps_transport;
    RpcRtpsMessage m_message;
};

class RTPSDiscoveryReceiver {
 public:
    RTPSDiscoveryReceiver(RTPSDiscoveryTransport* rtps_transport, RTPSDiscoveryTransportManager* manager)
        : m_topic(nullptr),
          m_subscriber(nullptr),
          m_reader(nullptr),
          m_participant(manager->m_participant),
          m_listener(rtps_transport) {}

    ~RTPSDiscoveryReceiver() {}

    int32_t run(const std::string& topic_name, const std::string& type_name) {
        vbsutil::xmlparser::TopicQos tqos = ::vbsutil::xmlparser::getDefaultTopicQos();

        m_topic = m_participant->create_topic(topic_name, type_name, tqos);
        if (m_topic == nullptr) {
            RpcLogError(RPC_DISCOVERY, ReturnMessage::RTPS_ERROR, "create topic fail: " << topic_name);
            return ReturnMessage::RTPS_ERROR;
        }

        vbsutil::xmlparser::SubscriberQos subqos = ::vbsutil::xmlparser::getDefaultSubscriberQos();

        m_subscriber = m_participant->create_subscriber(subqos, nullptr);
        if (m_subscriber == nullptr) {
            RpcLogError(RPC_DISCOVERY, ReturnMessage::RTPS_ERROR, "create subscriber fail");
            return ReturnMessage::RTPS_ERROR;
        }

        vbsutil::xmlparser::DataReaderQos rqos = ::vbsutil::xmlparser::getDefaultDataReaderQos();
        rqos.reliability().kind = ::evbs::edds::dds::RELIABLE_RELIABILITY_QOS;
        rqos.durability().kind = ::evbs::edds::dds::TRANSIENT_LOCAL_DURABILITY_QOS;
        rqos.history().kind = ::evbs::edds::dds::KEEP_ALL_HISTORY_QOS;

        m_reader = m_subscriber->create_datareader(m_topic, rqos, &m_listener);
        if (m_reader == nullptr) {
            RpcLogError(RPC_DISCOVERY, ReturnMessage::RTPS_ERROR, "create datareader fail");
            return ReturnMessage::RTPS_ERROR;
        }

        return ReturnMessage::OK;
    }

    void stop() {
        if (m_reader != nullptr) {
            m_subscriber->delete_datareader(m_reader);
        }
        if (m_topic != nullptr) {
            m_participant->delete_topic(m_topic);
        }
        if (m_subscriber != nullptr) {
            m_participant->delete_subscriber(m_subscriber);
        }
    }

    bool is_available() { return m_listener.is_matched(); }

 public:
    TopicImpl* m_topic;
    Subscriber* m_subscriber;
    DataReaderImpl* m_reader;
    DomainParticipantImpl* m_participant;
    RTPSDiscoveryReceiverListener m_listener;
};

RTPSDiscoveryTransport::RTPSDiscoveryTransport(std::string name, RTPSTransportRole type)
    : DiscoveryTransport(std::move(name)),
      m_type(type),
      m_rtps_manager(nullptr),
      m_sender(nullptr),
      m_receiver(nullptr) {
    m_transport_type = TransportType::RTPS;
}

RTPSDiscoveryTransport::~RTPSDiscoveryTransport() {}

int32_t RTPSDiscoveryTransport::run(recv_callback cb) {
    int32_t ret = 0;
    std::string sender_name;
    std::string receiver_name;

    if (m_type == RTPSTransportRole::REQUESTER) {
        sender_name = m_name + "_Request";
        receiver_name = m_name + "_Reply";
    } else if (m_type == RTPSTransportRole::REPLIER) {
        sender_name = m_name + "_Reply";
        receiver_name = m_name + "_Request";
    }

    m_cb = std::move(cb);

    m_rtps_manager = new RTPSDiscoveryTransportManager();

    ret = m_rtps_manager->run(7);
    if (ret != ReturnMessage::OK) {
        return ret;
    }

    m_sender = new RTPSDiscoverySender(this, m_rtps_manager);

    ret = m_sender->run(sender_name, m_rtps_manager->m_type_name);
    if (ret != ReturnMessage::OK) {
        return ret;
    }

    m_receiver = new RTPSDiscoveryReceiver(this, m_rtps_manager);

    ret = m_receiver->run(receiver_name, m_rtps_manager->m_type_name);
    if (ret != ReturnMessage::OK) {
        return ret;
    }

    return ReturnMessage::OK;
}

void RTPSDiscoveryTransport::stop() {
    if (m_receiver != nullptr) {
        m_receiver->stop();
        delete m_receiver;
        m_receiver = nullptr;
    }

    if (m_sender != nullptr) {
        m_sender->stop();
        delete m_sender;
        m_sender = nullptr;
    }

    if (m_rtps_manager != nullptr) {
        m_rtps_manager->stop();
        delete m_rtps_manager;
    }
}

int32_t RTPSDiscoveryTransport::send(void* data, size_t dataLength, const std::string& remote_address) {
    int32_t ret = 0;

    if (m_type == RTPSTransportRole::REQUESTER) {
        ret = m_sender->send(data, dataLength);
    } else if (m_type == RTPSTransportRole::REPLIER) {
        ret = m_sender->send(data, dataLength, remote_address);  //guid
    }

    if (ret != ReturnMessage::OK) {
        RpcLogError(RPC_DISCOVERY, ret, "send fail");
        return ret;
    }

    return ReturnMessage::OK;
}

bool RTPSDiscoveryTransport::is_available() {
    return m_sender->is_available() && m_receiver->is_available();
}

}  // namespace transport
}  // namespace rpc
}  // namespace vbs
