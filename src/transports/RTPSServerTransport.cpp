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
#include <mutex>
#include <utility>
#include <utils/RpcLog.h>
#include <utils/Messages.h>
#include "RTPSServerTransport.h"
#include "../server/RpcServerTransportManager.h"

#include "dds/RpcRtpsTransportPubSubTypes.h"

#include <domain/DomainParticipantFactoryInner.hpp>
#include <domain/DomainParticipantImpl.hpp>

#include <pub/Publisher.hpp>
#include <pub/DataWriterImpl.hpp>
#include <pub/DataWriterListenerInner.hpp>

#include <sub/Subscriber.hpp>
#include <sub/DataReaderImpl.hpp>
#include <sub/DataReaderListenerInner.hpp>

namespace vbs {
namespace rpc {
namespace transport {

class RTPSTransportManager {
 public:
    RTPSTransportManager() : m_participant(nullptr) {}

    ~RTPSTransportManager() {}

    int32_t run(uint8_t id) {
        vbs::DomainParticipantQosInner pqos = vbs::PARTICIPANT_QOS_DEFAULT;
        pqos.wire_protocol().builtin.discovery_config.discoveryProtocol =
            ::evbs::ertps::rtps::DiscoveryProtocol::SIMPLE;
        m_participant = ::vbs::DomainParticipantFactoryInner::get_instance()->create_participant(id, pqos);
        if (m_participant == nullptr) {
            RpcLogError(RPC_SERVER, ReturnMessage::RTPS_ERROR, "create participant fail");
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

class RTPSSession : public Session {
 public:
    RTPSSession(const ::evbs::ertps::rtps::GUID_t& GUID, RTPSServerTransport* rtps_transport)
        : GUID_(GUID), rtps_transport_(rtps_transport) {}

    virtual ~RTPSSession() {}

    int32_t sync_send(void* data, size_t dataLength) { return rtps_transport_->sync_send(data, dataLength, this); }

    int32_t sync_recv(char* buffer, size_t bufferLength, size_t& dataToRead) {
        return rtps_transport_->sync_recv(buffer, bufferLength, dataToRead, this);
    }

    int32_t async_send(void* data, size_t dataLength) { return rtps_transport_->async_send(data, dataLength, this); }

    ::evbs::ertps::rtps::GUID_t& GUID() { return GUID_; }

    void close() {}

 public:
    ::evbs::ertps::rtps::GUID_t GUID_;
    RTPSServerTransport* rtps_transport_;
};

class RTPSSenderListener : public ::vbs::DataWriterListenerInner {
 public:
    RTPSSenderListener(RTPSServerTransport* rtps_transport) : m_rtps_transport(rtps_transport) {}

    virtual ~RTPSSenderListener() {}

    void on_publication_matched(vbs::DataWriterImpl* writer,
                                const ::evbs::edds::dds::PublicationMatchedStatus& info) override {
        (void)writer;
        if (info.current_count_change == 1) {
            RpcLogInfo(RPC_SERVER, "Matched!");
        } else if (info.current_count_change == -1) {
            RpcLogInfo(RPC_SERVER, "Unmatched!");
        } else {
            RpcLogError(RPC_SERVER, ReturnMessage::RTPS_ERROR,
                        "current_count_change " << info.current_count_change << " is invalid");
        }
    }

 public:
    RTPSServerTransport* m_rtps_transport;
};

class RTPSSender {
 public:
    RTPSSender(RTPSServerTransport* rtps_transport, RTPSTransportManager* manager)
        : m_topic(nullptr),
          m_publisher(nullptr),
          m_writer(nullptr),
          m_participant(manager->m_participant),
          m_listener(rtps_transport) {}

    ~RTPSSender() {}

    int32_t run(const std::string& topic_name, const std::string& type_name) {
        vbsutil::xmlparser::TopicQos tqos = ::vbsutil::xmlparser::getDefaultTopicQos();

        m_topic = m_participant->create_topic(topic_name, type_name, tqos);
        if (m_topic == nullptr) {
            RpcLogError(RPC_SERVER, ReturnMessage::RTPS_ERROR, "create topic fail:" << topic_name);
            return ReturnMessage::RTPS_ERROR;
        }

        vbsutil::xmlparser::PublisherQos pubqos = ::vbsutil::xmlparser::getDefaultPublisherQos();

        m_publisher = m_participant->create_publisher(pubqos, nullptr);
        if (m_publisher == nullptr) {
            RpcLogError(RPC_SERVER, ReturnMessage::RTPS_ERROR, "create publisher fail");
            return ReturnMessage::RTPS_ERROR;
        }

        vbsutil::xmlparser::DataWriterQos wqos = ::vbsutil::xmlparser::getDefaultDataWriteQos();
        wqos.reliability().kind = ::evbs::edds::dds::RELIABLE_RELIABILITY_QOS;
        wqos.durability().kind = ::evbs::edds::dds::TRANSIENT_LOCAL_DURABILITY_QOS;
        wqos.history().kind = ::evbs::edds::dds::KEEP_ALL_HISTORY_QOS;

        m_writer = m_publisher->create_datawriter(m_topic, wqos, &m_listener);
        if (m_writer == nullptr) {
            RpcLogError(RPC_SERVER, ReturnMessage::RTPS_ERROR, "create datawriter( fail");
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

    int32_t send(void* data, size_t dataLength, ::evbs::ertps::rtps::GUID_t& GUID) {
        bool ret = false;
        RpcRtpsMessage msg;

        if (m_writer == nullptr) {
            return ReturnMessage::SEND_FAILED;  // avoid send error handle!
        }

        msg.message(std::string(static_cast<const char*>(data), dataLength));

        RpcLogInfo(RPC_SERVER, "send to GUID: " << GUID << "reply message size: " << msg.message().size());

        ret = m_writer->write(&msg);
        if (ret != true) {
            RpcLogError(RPC_SERVER, ReturnMessage::RTPS_ERROR, "writer send message fail");
            return ReturnMessage::RTPS_ERROR;
        }

        return ReturnMessage::OK;
    }

 public:
    TopicImpl* m_topic;
    vbs::Publisher* m_publisher;
    vbs::DataWriterImpl* m_writer;
    DomainParticipantImpl* m_participant;
    RTPSSenderListener m_listener;
};

class RTPSReceiverListener : public ::vbs::DataReaderListenerInner {
 public:
    RTPSReceiverListener(RTPSServerTransport* rtps_transport) : m_rtps_transport(rtps_transport) {}

    virtual ~RTPSReceiverListener() {}

    void on_data_available(vbs::DataReaderImpl* reader) override {
        unsigned char* buffer = nullptr;
        uint32_t length = 0;
        std::string guid;
        ::vbs::SampleInfoInner info;

        if (reader->take_next_sample(&m_message, &info) == ReturnCode_t::RETCODE_OK) {
            if (info.instance_state == vbs::ALIVE_INSTANCE_STATE) {
                guid = get_guid(info.sample_identity.writer_guid());

                const char* cstr = m_message.message().c_str();  //TODO, FXIME

                buffer = reinterpret_cast<unsigned char*>(const_cast<char*>(cstr));
                length = m_message.message().size();

                RpcLogInfo(RPC_SERVER, "recv message size: " << length);

                m_rtps_transport->m_manager->on_message_received(guid, buffer, length);
            }
        }
    }

    void on_subscription_matched(vbs::DataReaderImpl* reader,
                                 const ::evbs::edds::dds::SubscriptionMatchedStatus& info) override {
        (void)reader;
        std::string guid;
        Session* session = nullptr;
        RTPSSession* rtps_session = nullptr;

        auto GUID = static_cast<const ::evbs::ertps::rtps::GUID_t&>(info.last_publication_handle);

        if (info.current_count_change == 1) {
            RpcLogInfo(RPC_SERVER, "Matched: " << GUID);

            rtps_session = new RTPSSession(GUID, m_rtps_transport);

            m_rtps_transport->m_mutex.lock();
            m_rtps_transport->m_session_set.insert(rtps_session);
            m_rtps_transport->m_mutex.unlock();

            guid = get_guid(GUID);

            m_rtps_transport->m_manager->on_connection_created(guid, rtps_session);

        } else if (info.current_count_change == -1) {
            RpcLogInfo(RPC_SERVER, "Unmatched: " << GUID);

            guid = get_guid(GUID);

            m_rtps_transport->m_manager->on_connection_destroyed(guid, session);

            rtps_session = dynamic_cast<RTPSSession*>(session);
            if (rtps_session == nullptr) {
                return;
            }

            m_rtps_transport->m_mutex.lock();
            m_rtps_transport->m_session_set.erase(rtps_session);
            rtps_session->close();
            delete rtps_session;
            m_rtps_transport->m_mutex.unlock();
        } else {
            RpcLogError(RPC_SERVER, ReturnMessage::RTPS_ERROR,
                        "current_count_change " << info.current_count_change << " is invalid\n");
        }
    }

 private:
    std::string get_guid(const ::evbs::ertps::rtps::GUID_t& guid) {
        std::ostringstream oss;
        oss << guid.guidPrefix << "|" << guid.entityId;
        return oss.str();
    }

 public:
    RTPSServerTransport* m_rtps_transport;
    RpcRtpsMessage m_message;
};

class RTPSReceiver {
 public:
    RTPSReceiver(RTPSServerTransport* rtps_transport, RTPSTransportManager* manager)
        : m_topic(nullptr),
          m_subscriber(nullptr),
          m_reader(nullptr),
          m_participant(manager->m_participant),
          m_listener(rtps_transport) {}

    ~RTPSReceiver() {}

    int32_t run(const std::string& topic_name, const std::string& type_name) {
        vbsutil::xmlparser::TopicQos tqos = ::vbsutil::xmlparser::getDefaultTopicQos();

        m_topic = m_participant->create_topic(topic_name, type_name, tqos);
        if (m_topic == nullptr) {
            RpcLogError(RPC_SERVER, ReturnMessage::RTPS_ERROR, "create topic fail: " << topic_name);
            return ReturnMessage::RTPS_ERROR;
        }

        vbsutil::xmlparser::SubscriberQos subqos = ::vbsutil::xmlparser::getDefaultSubscriberQos();

        m_subscriber = m_participant->create_subscriber(subqos, nullptr);
        if (m_subscriber == nullptr) {
            RpcLogError(RPC_SERVER, ReturnMessage::RTPS_ERROR, "create subscriber fail");
            return ReturnMessage::RTPS_ERROR;
        }

        vbsutil::xmlparser::DataReaderQos rqos = ::vbsutil::xmlparser::getDefaultDataReaderQos();
        rqos.reliability().kind = ::evbs::edds::dds::RELIABLE_RELIABILITY_QOS;
        rqos.durability().kind = ::evbs::edds::dds::TRANSIENT_LOCAL_DURABILITY_QOS;
        rqos.history().kind = ::evbs::edds::dds::KEEP_ALL_HISTORY_QOS;

        m_reader = m_subscriber->create_datareader(m_topic, rqos, &m_listener);
        if (m_reader == nullptr) {
            RpcLogError(RPC_SERVER, ReturnMessage::RTPS_ERROR, "create datareader fail");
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

 public:
    TopicImpl* m_topic;
    Subscriber* m_subscriber;
    DataReaderImpl* m_reader;
    DomainParticipantImpl* m_participant;
    RTPSReceiverListener m_listener;
};

RTPSServerTransport::RTPSServerTransport(server::RpcServerTransportManager* manager, const std::string& name)
    : ServerTransport(manager), m_name(name), m_rtps_manager(nullptr), m_sender(nullptr), m_receiver(nullptr) {}

RTPSServerTransport::~RTPSServerTransport() {}

int32_t RTPSServerTransport::run() {
    int32_t ret = 0;
    std::string sender_name = m_name + "_Reply";
    std::string receiver_name = m_name + "_Request";

    m_rtps_manager = new RTPSTransportManager();

    ret = m_rtps_manager->run(7);
    if (ret != ReturnMessage::OK) {
        return ret;
    }

    m_sender = new RTPSSender(this, m_rtps_manager);

    ret = m_sender->run(sender_name, m_rtps_manager->m_type_name);
    if (ret != ReturnMessage::OK) {
        return ret;
    }

    m_receiver = new RTPSReceiver(this, m_rtps_manager);

    ret = m_receiver->run(receiver_name, m_rtps_manager->m_type_name);
    if (ret != ReturnMessage::OK) {
        return ret;
    }

    return ReturnMessage::OK;
}

void RTPSServerTransport::stop() {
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

    //shutdown may throw exceptions, thus use lock_guard
    {
        std::lock_guard<std::mutex> lock(m_mutex);

        for (const auto& rtps_session : m_session_set) {
            rtps_session->close();
            delete rtps_session;
        }
    }

    if (m_rtps_manager != nullptr) {
        m_rtps_manager->stop();
        delete m_rtps_manager;
    }
}

int32_t RTPSServerTransport::sync_send(void* data, size_t dataLength, Session* session) {
    int32_t ret = 0;
    RTPSSession* rtps_session = nullptr;

    if (data == nullptr || session == nullptr) {
        return ReturnMessage::BAD_PARAMETER;
    }

    rtps_session = dynamic_cast<RTPSSession*>(session);
    if (rtps_session == nullptr) {
        return ReturnMessage::BAD_PARAMETER;
    }

    m_mutex.lock();

    if (m_session_set.count(rtps_session) == 0) {
        m_mutex.unlock();
        return ReturnMessage::SEND_FAILED;
    }

    rtps_session->lock();
    ret = m_sender->send(data, dataLength, rtps_session->GUID());
    if (ret != ReturnMessage::OK) {
        rtps_session->unlock();
        m_mutex.unlock();
        RpcLogError(RPC_SERVER, ret, "send fail");
        return ret;
    }
    rtps_session->unlock();

    m_mutex.unlock();

    RpcLogInfo(RPC_SERVER, "server send response : " << dataLength);

    return ReturnMessage::OK;
}

int32_t RTPSServerTransport::sync_recv(char* buffer, size_t bufferLength, size_t& dataToRead, Session* session) {
    (void)buffer;
    (void)bufferLength;
    (void)dataToRead;
    (void)session;

    return ReturnMessage::UNIMPLEMENTED;
}

int32_t RTPSServerTransport::async_send(void* data, size_t dataLength, Session* session) {
    return sync_send(data, dataLength, session);
}

std::string& RTPSServerTransport::name() {
    return m_name;
}

}  // namespace transport
}  // namespace rpc
}  // namespace vbs
