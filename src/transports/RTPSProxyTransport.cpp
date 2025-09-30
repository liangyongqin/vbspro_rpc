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

#include <unistd.h>
#include <thread>
#include <chrono>
#include <functional>
#include <transports/RTPSProxyTransport.h>
#include <client/ProxyMB.h>
#include <time.h>
#include <sys/time.h>
#include <asio.hpp>
#include <fstream>
#include <iostream>
#include <cstring>
#include <mutex>
#include <condition_variable>
#include <utils/RpcLog.h>
#include "../strategies/ThreadPoolStrategy.h"
#include "transports/ProxyTransport.h"

#include <edds/rtps/common/Types.h>
#include <ertps/attributes/ParticipantAttributes.h>
#include <ertps/attributes/PublisherAttributes.h>
#include <ertps/attributes/SubscriberAttributes.h>
#include "dds/RpcRtpsTransportPubSubTypes.h"
#include "domain/DomainParticipantImpl.hpp"
#include "pub/DataWriterImpl.hpp"
#include <pub/DataWriterListenerInner.hpp>
#include <pub/Publisher.hpp>
#include <deps/common/TypeSupport.hpp>
#include <xmlparser/qos/XMLDataWriterQos.hpp>
#include <domain/DomainParticipantFactoryInner.hpp>
#include <xmlparser/qos/XMLPublisherQos.hpp>
#include <edds/rtps/resources/ResourceManagement.h>
#include <edds/rtps/attributes/PropertyPolicy.h>
#include <ertps/xmlparser/XMLProfileManager.h>
#include <sub/DataReaderImpl.hpp>
#include <sub/SampleInfoInner.hpp>
#include <sub/Subscriber.hpp>
#include <xmlparser/qos/XMLSubscriberQos.hpp>
#include <xmlparser/qos/XMLDataReaderQos.hpp>
#include <sub/DataReaderListenerInner.hpp>

namespace vbs {
namespace rpc {
namespace transport {
using namespace ::evbs::edds::dds;
using namespace ::evbs::ertps::rtps;
using namespace ::evbs::ertps::types;

class RpcRtpsTransportPublisher {
 public:
    RpcRtpsTransportPublisher()
        : participant_(nullptr),
          publisher_(nullptr),
          topic_(nullptr),
          writer_(nullptr),
          type_(new RpcRtpsMessagePubSubType()) {}

    ~RpcRtpsTransportPublisher() {
        if (writer_ != nullptr) {
            publisher_->delete_datawriter(writer_);
        }
        if (publisher_ != nullptr) {
            participant_->delete_publisher(publisher_);
        }
        if (topic_ != nullptr) {
            participant_->delete_topic(topic_);
        }
    }

    bool init(const std::string& topic_name) {
        //REGISTER THE TYPE
        type_.register_type(participant_);

        //CREATE THE PUBLISHER
        vbsutil::xmlparser::PublisherQos pub_Qos = ::vbsutil::xmlparser::getDefaultPublisherQos();
        publisher_ = participant_->create_publisher(pub_Qos, nullptr);
        if (publisher_ == nullptr) {
            return false;
        }

        /* Update DataWriterQoS from xml profile data */
        // std::string profile_name = "publisher_profile";

        dw_qos_ = ::vbsutil::xmlparser::getDefaultDataWriteQos();  //DATAWRITER_QOS_DEFAULT;
        dw_qos_.reliability().kind = ::evbs::edds::dds::RELIABLE_RELIABILITY_QOS;
        dw_qos_.durability().kind = ::evbs::edds::dds::TRANSIENT_LOCAL_DURABILITY_QOS;
        dw_qos_.history().kind = ::evbs::edds::dds::KEEP_ALL_HISTORY_QOS;

        //CREATE THE TOPIC
        vbsutil::xmlparser::TopicQos topic_qos = ::vbsutil::xmlparser::getDefaultTopicQos();
        topic_ = participant_->create_topic(topic_name, type_.get_type_name(), topic_qos);

        if (topic_ == nullptr) {
            return false;
        }
        // CREATE THE WRITER
        dw_qos_.endpoint().history_memory_policy = MemoryManagementPolicy::PREALLOCATED_WITH_REALLOC_MEMORY_MODE;
        writer_ = publisher_->create_datawriter(topic_, dw_qos_, &listener_);
        if (writer_ == nullptr)  //err seg ybw
        {
            return false;
        }

        return true;
    }

    void set_transport(RTPSProxyTransport* in_transport) { m_rtpstransport = in_transport; }

    void set_participant(DomainParticipantImpl* in_participant) { participant_ = in_participant; }

    ReturnMessage send(const std::string& message) {
        if (listener_.matched != 0) {
            // Publication code
            vbs::rpc::transport::RpcRtpsMessage st;
            st.message(message);

            writer_->write(&st);
            return ReturnMessage::OK;
        } else {
            (void)message;
            return ReturnMessage::SERVER_NOT_FOUND;
        }
    }

    DomainParticipantImpl* participant_;
    vbs::Publisher* publisher_;
    TopicImpl* topic_;
    vbs::DataWriterImpl* writer_;
    vbs::TypeSupport type_;

    // QoS Profiles
    vbsutil::xmlparser::DataWriterQos dw_qos_;
    class PubListener : public ::vbs::DataWriterListenerInner {
     public:
        PubListener() = default;

        ~PubListener() override = default;

        void on_publication_matched(vbs::DataWriterImpl*,
                                    const ::evbs::edds::dds::PublicationMatchedStatus& info) override {
            if (info.current_count_change == 1) {
                matched = info.total_count;
                m_rtpstransport->handle_connect(1, 0);
            } else if (info.current_count_change == -1) {
                matched = info.total_count;
                m_rtpstransport->connect_fail();
                m_rtpstransport->handle_connect(0, 0);
                RpcLogInfo(RPC_CLIENT, "Subscriber unmatched.");
            } else {
                RpcLogWarning(RPC_CLIENT,
                              "info.current_count_change: "
                                  << info.current_count_change
                                  << " is not a valid value for PublicationMatchedStatus current count change");
            }
        }

        void set_transport(RTPSProxyTransport* in_transport) { m_rtpstransport = in_transport; }

        int matched = 0;
        RTPSProxyTransport* m_rtpstransport = nullptr;
    } listener_;

    RTPSProxyTransport* m_rtpstransport = nullptr;
};

class RpcRtpsTransportSubscriber {
 public:
    RpcRtpsTransportSubscriber()
        : participant_(nullptr),
          subscriber_(nullptr),
          topic_(nullptr),
          reader_(nullptr),
          type_(new RpcRtpsMessagePubSubType()) {}

    ~RpcRtpsTransportSubscriber() {
        if (reader_ != nullptr) {
            subscriber_->delete_datareader(reader_);
        }
        if (topic_ != nullptr) {
            participant_->delete_topic(topic_);
        }
        if (subscriber_ != nullptr) {
            participant_->delete_subscriber(subscriber_);
        }
    }

    bool init(const std::string& topic_name) {
        //REGISTER THE TYPE
        type_.register_type(participant_);

        //CREATE THE SUBSCRIBER
        vbsutil::xmlparser::SubscriberQos sub_Qos = ::vbsutil::xmlparser::getDefaultSubscriberQos();
        subscriber_ = participant_->create_subscriber(sub_Qos, nullptr);
        if (subscriber_ == nullptr) {
            return false;
        }

        /* Update DataReaderQoS from xml profile data */
        // std::string profile_name = "subscriber_profile";

        dr_qos_ = ::vbsutil::xmlparser::getDefaultDataReaderQos();  //DATAREADER_QOS_DEFAULT;
        dr_qos_.reliability().kind = ::evbs::edds::dds::RELIABLE_RELIABILITY_QOS;
        dr_qos_.durability().kind = ::evbs::edds::dds::TRANSIENT_LOCAL_DURABILITY_QOS;
        dr_qos_.history().kind = ::evbs::edds::dds::KEEP_ALL_HISTORY_QOS;

        //CREATE THE TOPIC
        vbsutil::xmlparser::TopicQos topic_qos = ::vbsutil::xmlparser::getDefaultTopicQos();
        topic_ = participant_->create_topic(topic_name, type_.get_type_name(), topic_qos);
        if (topic_ == nullptr) {
            return false;
        }

        //CREATE THE READER
        dr_qos_.endpoint().history_memory_policy = MemoryManagementPolicy::PREALLOCATED_WITH_REALLOC_MEMORY_MODE;
        reader_ = subscriber_->create_datareader(topic_, dr_qos_, &listener_);
        if (reader_ == nullptr) {
            return false;
        }

        return true;
    }

    void set_transport(RTPSProxyTransport* in_transport) { m_rtpstransport = in_transport; }

    void set_participant(DomainParticipantImpl* in_participant) { participant_ = in_participant; }

    DomainParticipantImpl* participant_;
    Subscriber* subscriber_;
    TopicImpl* topic_;
    DataReaderImpl* reader_;
    vbs::TypeSupport type_;

    // QoS Profiles
    vbsutil::xmlparser::DataReaderQos dr_qos_;

    class SubListener : public ::vbs::DataReaderListenerInner {
     public:
        SubListener() = default;

        ~SubListener() override = default;

        void on_data_available(vbs::DataReaderImpl* reader) override {
            m_rtpstransport->recv_lock.lock();
            // Take data
            RpcRtpsMessage st;
            vbs::SampleInfoInner info;
            reader->take_next_sample(&st, &info);
            recv_buf = st.message();
            // Print your structure data here.
            ++samples;

            m_rtpstransport->handle_recv(recv_buf.c_str(), recv_buf.length());
        }

        void on_subscription_matched(vbs::DataReaderImpl*,
                                     const ::evbs::edds::dds::SubscriptionMatchedStatus& info) override {
            if (info.current_count_change == 1) {
                matched = info.total_count;
                RpcLogInfo(RPC_CLIENT, "Subscriber matched.");
                m_rtpstransport->handle_connect(1, 1);
            } else if (info.current_count_change == -1) {
                matched = info.total_count;
                RpcLogInfo(RPC_CLIENT, "Subscriber unmatched.");
                m_rtpstransport->connect_fail();
                m_rtpstransport->handle_connect(0, 1);
            } else {
                RpcLogWarning(RPC_CLIENT,
                              "info.current_count_change is: "
                                  << info.current_count_change
                                  << " is not a valid value for SubscriptionMatchedStatus current count change");
            }
        }

        void set_transport(RTPSProxyTransport* in_transport) { m_rtpstransport = in_transport; }

        int matched = 0;
        uint32_t samples = 0;
        RTPSProxyTransport* m_rtpstransport = nullptr;
        std::string recv_buf;
    } listener_;

    RTPSProxyTransport* m_rtpstransport = nullptr;
};

class RTPSProxyTransportHandler {
 public:
    RTPSProxyTransportHandler() : pub_endpoint(NULL), sub_endpoint(NULL) {
        pub_endpoint = new RpcRtpsTransportPublisher();
        sub_endpoint = new RpcRtpsTransportSubscriber();
    }

    ~RTPSProxyTransportHandler() {
        if (pub_endpoint != NULL) {
            delete pub_endpoint;
        }
        if (sub_endpoint != NULL) {
            delete sub_endpoint;
        }
    }

    RpcRtpsTransportPublisher* pub_endpoint;
    RpcRtpsTransportSubscriber* sub_endpoint;
};

}  // namespace transport
}  // namespace rpc
}  // namespace vbs

vbs::rpc::transport::RTPSProxyTransport::RTPSProxyTransport(const char* const& in_proxy_topic_name,
                                                            const char* const& in_service_topic_name) {
    proxyTopicName = in_proxy_topic_name;
    serviceTopicName = in_service_topic_name;
    connect_flag = 0;
    pub_connect_flag = 0;
    sub_connect_flag = 0;
    delete_flag = false;
    vbs::DomainParticipantQosInner pqos;
    pqos.name("Participant_rpc");
    pqos.wire_protocol().builtin.discovery_config.discoveryProtocol = ::evbs::ertps::rtps::DiscoveryProtocol::SIMPLE;
    transport_participant_ = DomainParticipantFactoryInner::get_instance()->create_participant(RPC_DOMAIN, pqos);
    m_handlerInfo = new vbs::rpc::transport::RTPSProxyTransportHandler();

    m_handlerInfo->pub_endpoint->set_participant(transport_participant_);
    m_handlerInfo->sub_endpoint->set_participant(transport_participant_);
    m_handlerInfo->pub_endpoint->set_transport(this);
    m_handlerInfo->sub_endpoint->set_transport(this);
}

vbs::rpc::transport::RTPSProxyTransport::~RTPSProxyTransport() {
    if (m_handlerInfo != NULL) {
        delete m_handlerInfo;
    }
    DomainParticipantFactoryInner::get_instance()->delete_participant(transport_participant_);

    m_proxyMB->clearClassRegistry();
}

bool vbs::rpc::transport::RTPSProxyTransport::initconnect() {
    run_task_queue();
    connect_fail();

    m_handlerInfo->sub_endpoint->listener_.set_transport(this);
    m_handlerInfo->pub_endpoint->listener_.set_transport(this);

    m_handlerInfo->sub_endpoint->init(proxyTopicName);
    m_handlerInfo->pub_endpoint->init(serviceTopicName);

    return true;
}

bool vbs::rpc::transport::RTPSProxyTransport::connect() {
    if (connect_flag == 0) {
        return false;
    } else {
        return true;
    }
}

void vbs::rpc::transport::RTPSProxyTransport::handle_connect(int32_t flag, int32_t pubsub) {
    if (pubsub == 0) {
        //pub
        pub_connect_flag = flag;
    } else if (pubsub == 1) {
        //sub
        sub_connect_flag = flag;
    }
    if (pub_connect_flag == 1 && sub_connect_flag == 1) {
        connect_flag = 1;
    }
}

bool vbs::rpc::transport::RTPSProxyTransport::send(const void* const buffer, const size_t bufferSize) {
    if (buffer != NULL) {
        const char* charBuffer = static_cast<const char*>(buffer);
        std::string send_buf(charBuffer, bufferSize);
        m_handlerInfo->pub_endpoint->send(send_buf);
        return true;
    } else {
        RpcLogWarning(RPC_CLIENT, "data is null");
    }

    return false;
}

// LCOV_EXCL_START
int32_t vbs::rpc::transport::RTPSProxyTransport::receive(void* buffer, const size_t bufferSize, size_t& dataToRead) {
    //NOT UNNECESSARY
    (void)buffer;
    (void)bufferSize;
    (void)dataToRead;

    return -1;
}
// LCOV_EXCL_STOP

void vbs::rpc::transport::RTPSProxyTransport::close_sockfd() {
    //NOT UNNECESSARY
}

void vbs::rpc::transport::RTPSProxyTransport::shutdown() {
    //NOT UNNECESSARY
}

// LCOV_EXCL_START
bool vbs::rpc::transport::RTPSProxyTransport::reconnect() {
    // 重置退避状态
    resetBackoffState();

    while (1) {
        m_reconnectCount++;

        // 计算当前应该等待的退避间隔
        try {
            auto backoff_interval = calculateBackoffInterval();
            RpcLogDebug(RPC_PROXY,
                        "Reconnect attempt " << m_reconnectCount << ", waiting " << backoff_interval.count() << "ms");
            std::this_thread::sleep_for(backoff_interval);
        } catch (const std::exception& e) {
            RpcLogWarning(RPC_PROXY, "Backoff interval calculation failed: " << e.what());
            std::this_thread::sleep_for(INITIAL_INTERVAL);
        }

        recv_lock.lock();
        if (delete_flag == true) {
            recv_lock.unlock();
            return false;
        }
        if (connect()) {
            close_flag = false;
            recv_lock.unlock();
            RpcLogDebug(RPC_PROXY, "RTPS Reconnect successful after " << m_reconnectCount << " attempts");
            break;
        }
        recv_lock.unlock();

        // 更新上次重连时间
        m_lastReconnectTime = std::chrono::steady_clock::now();
    }

    return true;
}

void vbs::rpc::transport::RTPSProxyTransport::handle_recv() {
    //NOT UNNECESSARY
}
// LCOV_EXCL_STOP

void vbs::rpc::transport::RTPSProxyTransport::handle_recv(const char* recv_buf, size_t recv_size) {
    int retCode = 0;

    //deal rpc msg
    {
        size_t responseBufferUse = MSG_HEADER_SIZE;
        rpc_message = const_cast<char*>(recv_buf + MSG_HEADER_SIZE);
        rpc_message_size = recv_size - MSG_HEADER_SIZE;
        char* responsebuf = const_cast<char*>(recv_buf);
        vbsutil::ecdr::FastBuffer cdrBuffer(responsebuf, responseBufferUse);
        vbsutil::ecdr::Cdr dcdr(cdrBuffer);

        RpcLogInfo(RPC_CLIENT, "[Line:" << __LINE__ << "] handle_recv: magic " << std::showbase << std::hex
                                        << msg_head.magic_num << "; msgcode " << msg_head.msg_type << "; seq "
                                        << msg_head.sn << "; length " << msg_head.body_len);
        if (retCode == 0 && responseBufferUse >= 32) {
            try {
                msg_head.deserialize(dcdr);
            } catch (const std::exception& ex) {  // LCOV_EXCL_START
                RpcLogError(RPC_CLIENT, ReturnMessage::DESERIALIZE_FAILED,
                            "handle recv deserialize msg head caught exception: " << ex.what());
            }  // LCOV_EXCL_STOP

            RpcLogInfo(RPC_CLIENT, "[Line:" << __LINE__ << "] handle_recv: magic " << std::showbase << std::hex
                                            << msg_head.magic_num << "; msgcode " << msg_head.msg_type << "; seq "
                                            << msg_head.sn << "; length " << msg_head.body_len);
            if (msg_head.magic_num == RPCHEAD_MAGICNUM) {
                if ((msg_head.msg_type == RPC_MSG_NORM_RES) || (msg_head.msg_type == RPC_MSG_EVENT_ACK)) {
                    RpcLogInfo(RPC_CLIENT, "[Line:" << __LINE__ << "] handle_recv: useflag " << std::showbase
                                                    << std::hex << static_cast<int32_t>(Sync_OverTime_Stat.useflag)
                                                    << " msgseq " << msg_head.sn << " overtimeseq "
                                                    << Sync_OverTime_Stat.seqnum);
                    if ((WaitFlag::INUSE == Sync_OverTime_Stat.useflag) &&
                        (msg_head.sn == (uint32_t)Sync_OverTime_Stat.seqnum)) {
                        std::unique_lock<std::mutex> lockWait(Sync_OverTime_Stat.mutexWait);
                        Sync_OverTime_Stat.condWait.notify_one();
                        lockWait.unlock();
                    } else {
                        recv_lock.unlock();

                        Client_Stat_Record.rep_fail_num++;
                        RpcLogInfo(RPC_CLIENT, "client recv a response which is already timeout");
                    }
                } else if ((msg_head.msg_type == RPC_MSG_STREAM_RES) || (msg_head.msg_type == RPC_MSG_STREAM_STOP)) {
                    // execute task immediately
                    auto ret = get_task_queue()->executeTaskImmediately(msg_head.sn, vbs::rpc::ReturnMessage::OK);
                    if (ret == false) {
                        recv_lock.unlock();
                        Client_Stat_Record.rep_fail_num++;
                        RpcLogInfo(RPC_CLIENT, "client recv a response which is already timeout");
                    }
                } else if (msg_head.msg_type == RPC_MSG_FAIL) {
                    // seq find cond
                    if ((WaitFlag::INUSE == Sync_OverTime_Stat.useflag) &&
                        (msg_head.sn == (uint32_t)Sync_OverTime_Stat.seqnum)) {
                        std::unique_lock<std::mutex> lockWait(Sync_OverTime_Stat.mutexWait);
                        Sync_OverTime_Stat.condWait.notify_one();
                        lockWait.unlock();
                    } else {
                        auto ret = get_task_queue()->executeTaskImmediately(msg_head.sn, RPC_MSG_FAIL);
                        if (ret == false) {
                            recv_lock.unlock();
                            Client_Stat_Record.rep_fail_num++;
                            RpcLogInfo(RPC_CLIENT, "client recv a response which is already timeout");
                        }
                    }
                } else if (msg_head.msg_type == RPC_MSG_EVENT) {
                    int32_t usr_ret = vbs::rpc::ReturnMessage::OK;
                    size_t eventBufferUse = recv_size - MSG_HEADER_SIZE;
                    char* responsebuf = rpc_message;
                    recv_lock.unlock();

                    {
                        if (eventBufferUse > 0) {
                            vbsutil::ecdr::FastBuffer cdrBuffer(responsebuf, eventBufferUse);
                            vbsutil::ecdr::Cdr dcdr(cdrBuffer);

                            std::string interface_name_r, operation_name_r;
                            try {
                                dcdr.deserialize(interface_name_r);
                                dcdr.deserialize(operation_name_r);
                            } catch (const std::exception& ex) {  // LCOV_EXCL_START
                                RpcLogError(RPC_CLIENT, ReturnMessage::DESERIALIZE_FAILED,
                                            "handle recv get interface&operation name caught exception: " << ex.what());
                            }  // LCOV_EXCL_STOP

                            std::string class_name = interface_name_r + operation_name_r;
                            auto response_class = m_proxyMB->createInstance(class_name);
                            if (response_class != nullptr) {
                                response_class->deserialize(dcdr);
                            }
                            auto func = getEventCallback(class_name);
                            if (func != nullptr) {
                                func(usr_ret, response_class);
                            }
                            delete response_class;
                        }
                    }
                }
                // heartbeat
                else if (msg_head.msg_type == RPC_MSG_HEARTBEAT) {
                    // size_t heartbeatBufferUse = 0;
                    if (msg_head.body_len == MSG_TAILER_SIZE) {
                        recv_lock.unlock();
                        Client_Stat_Record.rep_success_num++;
                        RpcLogInfo(RPC_CLIENT, "handle recv: receive heartbeat msg msg_type: "
                                                   << msg_head.msg_type << "heartbeat_flag is: " << heartbeat_flag);
                    } else {
                        recv_lock.unlock();
                        Client_Stat_Record.rep_fail_num++;
                        RpcLogWarning(RPC_CLIENT, "handle recv err: err receive heartbeat msg msg_size is: "
                                                      << msg_head.body_len << "heartbeat_flag is: " << heartbeat_flag);
                    }
                } else {
                    recv_lock.unlock();

                    Client_Stat_Record.rep_fail_num++;
                    RpcLogWarning(RPC_CLIENT, "handle recv err: err reply msg msg_type: " << msg_head.msg_type);
                }

            } else {
                Client_Stat_Record.rep_fail_num++;  // LCOV_EXCL_START
                RpcLogWarning(RPC_CLIENT, "handle recv err: not received a cdr message");
                recv_lock.unlock();  // LCOV_EXCL_STOP
            }
        }
    }
}

int32_t vbs::rpc::transport::RTPSProxyTransport::sync_send(const char* const interface_name,
                                                           const char* const operation_name,
                                                           const vbs::rpc::RpcMessageType* request,
                                                           vbs::rpc::RpcMessageType* response,
                                                           std::chrono::nanoseconds expire) {
    socket_lock.lock();
    {
        uint32_t seq;
        uint32_t length;
        try {
            scdr.reset();
            scdr.jump(32);
            RpcLogDebug(RPC_CLIENT, "interface is " << interface_name << " operation is " << operation_name);
            scdr.serialize(interface_name);
            scdr.serialize(operation_name);
            // scdr << request;
            if (request != NULL) {
                request->serialize(scdr);
            }
            int32_t magic_tail = RPCTAIL_MAGICNUM;
            scdr << 0;          /* server func ret, not used in request */
            scdr << magic_tail; /* msg tail magic num */

            int32_t magic_num = RPCHEAD_MAGICNUM;
            int32_t msg_code = RPC_MSG_NORM_REQ;
            seq = Client_Stat_Record.req_num;
            Client_Stat_Record.req_num++;
            uint32_t msg_seq = seq;
            length = (uint32_t)scdr.getSerializedDataLength() - 32;

            scdr.reset();
            scdr << magic_num;
            scdr << msg_code;
            scdr << msg_seq;
            scdr << length;

            RpcLogInfo(RPC_CLIENT, "[Line:" << __LINE__ << "] handle_recv: magic " << std::showbase << std::hex
                                            << magic_num << " msgcode " << msg_code << " seq " << msg_seq << " length "
                                            << length << " connect flag " << connect_flag);

        } catch (std::exception& ex) {  // LCOV_EXCL_START
            RpcLogError(RPC_CLIENT, ReturnMessage::SERIALIZE_FAILED, "sync send caught exception: " << ex.what());
            socket_lock.unlock();
            return vbs::rpc::ReturnMessage::SERIALIZE_FAILED;
        }  // LCOV_EXCL_STOP

        char* buffer = serializeBuffer.getBuffer();

        if (connect_flag) {
            std::unique_lock<std::mutex> lockWait(Sync_OverTime_Stat.mutexWait);

            if (Sync_OverTime_Stat.useflag == WaitFlag::INUSE) {
                RpcLogWarning(RPC_CLIENT, "sync too many requests\n");
                socket_lock.unlock();
                return vbs::rpc::ReturnMessage::OUT_OF_RESOURCES;
            }

            Sync_OverTime_Stat.useflag = WaitFlag::INUSE;
            Sync_OverTime_Stat.seqnum = seq;

            if (send(buffer, (length + 32))) {
                Client_Stat_Record.req_success_num++;
                socket_lock.unlock();
            } else {
                Sync_OverTime_Stat.useflag = WaitFlag::UNUSED;  // LCOV_EXCL_START
                Sync_OverTime_Stat.seqnum = 0;
                Client_Stat_Record.req_fail_num++;
                socket_lock.unlock();
                return vbs::rpc::ReturnMessage::SEND_FAILED;
            }  // LCOV_EXCL_STOP

            std::cv_status cvsts;
            if ((expire != std::chrono::nanoseconds::max()) && (expire.count() != static_cast<int64_t>(-1))) {
                cvsts = Sync_OverTime_Stat.condWait.wait_for(lockWait, expire);
            } else {  // LCOV_EXCL_START
                Sync_OverTime_Stat.condWait.wait(lockWait);
                cvsts = std::cv_status::no_timeout;
            }  // LCOV_EXCL_STOP

            if (cvsts == std::cv_status::timeout) {
                Sync_OverTime_Stat.useflag = WaitFlag::UNUSED;
                Sync_OverTime_Stat.seqnum = 0;
                if (heartbeat_flag > m_proxyMB->m_heartbeat_threshold_count) {  // LCOV_EXCL_START
                    RpcLogWarning(RPC_CLIENT, "remote server is not responding");
                    return vbs::rpc::ReturnMessage::SERVER_NOT_RESPONDING;
                } else {  // LCOV_EXCL_STOP
                    RpcLogWarning(RPC_CLIENT, "client send request timeout, interface: "
                                                  << interface_name << ", operation: " << operation_name);
                    return vbs::rpc::ReturnMessage::TIMEOUT;
                }
            } else if (Sync_OverTime_Stat.useflag == WaitFlag::INUSE) {
                int32_t code = msg_head.msg_type;
                int32_t usr_ret = vbs::rpc::ReturnMessage::UNKNOWN;
                size_t responseBufferUse = rpc_message_size;
                char* responsebuf = rpc_message;
                recv_lock.unlock();

                if (rpc_message_size == msg_head.body_len) {
                    if (responseBufferUse > 0) {
                        vbsutil::ecdr::FastBuffer cdrBuffer(responsebuf, responseBufferUse);
                        vbsutil::ecdr::Cdr dcdr(cdrBuffer);

                        if (code == 1) {
                            std::string interface_name_r, operation_name_r;
                            try {
                                dcdr.deserialize(interface_name_r);
                                dcdr.deserialize(operation_name_r);
                            } catch (const std::exception& ex) {  // LCOV_EXCL_START
                                RpcLogError(RPC_CLIENT, ReturnMessage::DESERIALIZE_FAILED,
                                            "sync send get interface&operation name caught exception: " << ex.what());
                            }  // LCOV_EXCL_STOP

                            // find dcdr class
                            if (interface_name_r.compare(interface_name) == 0 &&
                                operation_name_r.compare(operation_name) == 0) {
                                if (response != NULL) {
                                    response->deserialize(dcdr);
                                }
                                usr_ret = vbs::rpc::ReturnMessage::OK;
                                try {
                                    int32_t server_func_ret;
                                    uint32_t msg_tail;
                                    dcdr >> server_func_ret;
                                    dcdr >> msg_tail;
                                    usr_ret = server_func_ret;

                                    if (msg_tail != RPCTAIL_MAGICNUM) {  // LCOV_EXCL_START
                                        RpcLogWarning(RPC_CLIENT, "remote msg tail err tail is: "
                                                                      << std::to_string(msg_tail)
                                                                      << " local msg tail is"
                                                                      << std::to_string(RPCTAIL_MAGICNUM));
                                    }            // LCOV_EXCL_STOP
                                } catch (...) {  // LCOV_EXCL_START
                                    RpcLogWarning(RPC_CLIENT, "catch exception in sync send deserialize msg");
                                }  // LCOV_EXCL_STOP
                                Client_Stat_Record.rep_success_num++;
                            } else {
                                Client_Stat_Record.rep_fail_num++;  // LCOV_EXCL_START
                                RpcLogWarning(RPC_CLIENT, "ERROR: Bad reply, reply to other operation");
                                usr_ret = vbs::rpc::ReturnMessage::MESSAGE_ERROR;  // LCOV_EXCL_STOP
                            }
                        } else if (code == -1) {
                            Client_Stat_Record.rep_fail_num++;
                            int32_t err_return;
                            std::string errormsg;
                            try {
                                dcdr.deserialize(err_return);
                                dcdr.deserialize(errormsg);
                                RpcLogInfo(RPC_CLIENT, "server return : " << err_return << " err: " << errormsg.data());
                            } catch (const std::exception& ex) {  // LCOV_EXCL_START
                                RpcLogError(RPC_CLIENT, ReturnMessage::DESERIALIZE_FAILED,
                                            "sync send code -1 caught exception: " << ex.what());
                                err_return = vbs::rpc::ReturnMessage::DESERIALIZE_FAILED;
                            }  // LCOV_EXCL_STOP
                            usr_ret = err_return;
                        } else {
                            Client_Stat_Record.rep_fail_num++;  // LCOV_EXCL_START
                            RpcLogWarning(RPC_CLIENT, "ERROR: CDR message is not a reply or error message");
                            usr_ret = vbs::rpc::ReturnMessage::MESSAGE_ERROR;  // LCOV_EXCL_STOP
                        }
                    }
                } else {
                    RpcLogWarning(RPC_CLIENT, "ERROR: sync receive err because receive func return "  // LCOV_EXCL_START
                                                  << "msg_size is: " << rpc_message_size
                                                  << "msg_head body length is: " << msg_head.body_len);
                    usr_ret = vbs::rpc::ReturnMessage::CLIENT_INTERNAL_ERROR;  // LCOV_EXCL_STOP
                }
                Sync_OverTime_Stat.useflag = WaitFlag::UNUSED;
                Sync_OverTime_Stat.seqnum = 0;
                return usr_ret;
            }
        } else {
            Client_Stat_Record.req_fail_num++;
            scdr.reset();
            socket_lock.unlock();
            RpcLogWarning(RPC_CLIENT, "ERROR: rtps sync send err because remote server not match: "
                                          << "serverTopic: " << serviceTopicName << "clientTopic: " << proxyTopicName);

            return vbs::rpc::ReturnMessage::SERVER_NOT_FOUND;
        }
    }
    return vbs::rpc::ReturnMessage::OK;  // LCOV_EXCL_LINE
}

int32_t vbs::rpc::transport::RTPSProxyTransport::async_send_handle(
    std::string interface_name, std::string operation_name,
    std::function<void(int32_t, vbs::rpc::RpcMessageType*)> func, std::chrono::nanoseconds expire, uint32_t seq,
    char* send_buffer, size_t send_size) {
    int32_t usr_ret = vbs::rpc::ReturnMessage::UNKNOWN;

    bool ret = get_task_queue()->addTaskRtps(interface_name, operation_name, seq, func, expire, this);
    if (!ret) {
        RpcLogWarning(RPC_CLIENT, "client fail to add async task, interface: " << interface_name << ", operation: "
                                                                               << operation_name << ", sn: " << seq);
        return vbs::rpc::ReturnMessage::NOT_ENABLED;
    }

    RpcLogInfo(RPC_CLIENT, "[Line:" << __LINE__ << "] async_send_handle: send buffer size " << std::showbase << std::hex
                                    << send_size << " seqnum " << seq);

    if (send(send_buffer, send_size)) {
        Client_Stat_Record.req_success_num++;
        socket_lock.unlock();
        return vbs::rpc::ReturnMessage::OK;
    } else {
        Client_Stat_Record.req_fail_num++;  // LCOV_EXCL_START
        socket_lock.unlock();
        return vbs::rpc::ReturnMessage::SEND_FAILED;
    }  // LCOV_EXCL_STOP

    return usr_ret;
}

int32_t vbs::rpc::transport::RTPSProxyTransport::async_send(
    const char* interface_name, const char* operation_name, const vbs::rpc::RpcMessageType* request,
    std::function<void(int32_t, vbs::rpc::RpcMessageType*)> func, std::chrono::nanoseconds expire) {
    socket_lock.lock();
    // Client_Stat_Record.update_mutex.lock();
    auto seq = Client_Stat_Record.async_num;

    Client_Stat_Record.req_num++;
    Client_Stat_Record.async_num = seq + 1;

    uint32_t length = 0;
    try {
        scdr.reset();
        scdr.jump(32);
        RpcLogDebug(RPC_CLIENT, "interface is " << interface_name << " operation is " << operation_name);
        scdr.serialize(interface_name);
        scdr.serialize(operation_name);
        if (request != NULL) {
            // scdr << request;
            request->serialize(scdr);
        }
        int32_t magic_tail = RPCTAIL_MAGICNUM;
        scdr << 0;          /* server func ret, not used in request */
        scdr << magic_tail; /* msg tail magic num */

        int32_t magic_num = RPCHEAD_MAGICNUM;
        int32_t msg_code = RPC_MSG_STREAM_REQ;

        uint32_t msg_seq = seq;
        length = (uint32_t)scdr.getSerializedDataLength() - 32;

        scdr.reset();
        scdr << magic_num;
        scdr << msg_code;
        scdr << msg_seq;
        scdr << length;

        RpcLogInfo(RPC_CLIENT, "[Line:" << __LINE__ << "] async_send: magic " << std::showbase << std::hex << magic_num
                                        << " msgcode " << msg_code << " seq " << msg_seq << " length " << length);

    } catch (std::exception& ex) {  // LCOV_EXCL_START
        RpcLogError(RPC_CLIENT, ReturnMessage::SERIALIZE_FAILED, "async send caught exception: " << ex.what());
        socket_lock.unlock();
        return vbs::rpc::ReturnMessage::SERIALIZE_FAILED;
    }  // LCOV_EXCL_STOP

    char* buffer = serializeBuffer.getBuffer();
    if (connect_flag) {
        try {
            auto ret = async_send_handle(interface_name, operation_name, func, expire, seq, buffer, length + 32);
            if (ret != vbs::rpc::ReturnMessage::OK) {
                return ret;
            }

        } catch (...) {
            socket_lock.unlock();
            RpcLogError(RPC_CLIENT, ReturnMessage::CATCH_EXCEPTION, "catch exception: async send");
            return ReturnMessage::CLIENT_INTERNAL_ERROR;
        }
    } else {
        Client_Stat_Record.req_fail_num++;
        scdr.reset();
        socket_lock.unlock();
        RpcLogWarning(RPC_CLIENT, "ERROR: async send err because remote server not match: "
                                      << "serverTopic: " << serviceTopicName << "clientTopic: " << proxyTopicName);
        return vbs::rpc::ReturnMessage::SERVER_NOT_FOUND;
    }

    return vbs::rpc::ReturnMessage::OK;
}

int32_t vbs::rpc::transport::RTPSProxyTransport::sync_send(const char* const interface_name,
                                                           const char* const operation_name,
                                                           const vbs::rpc::RpcMessageType* request,
                                                           vbs::rpc::RpcMessageType* response, int32_t expire) {
    std::chrono::nanoseconds nsDuration;
    if (expire != -1) {
        nsDuration = std::chrono::nanoseconds(static_cast<int64_t>(expire) * 1000 * 1000);
    } else {
        nsDuration = std::chrono::nanoseconds::max();  //LCOV_EXCL_LINE
    }
    return sync_send(interface_name, operation_name, request, response, nsDuration);
}

int32_t vbs::rpc::transport::RTPSProxyTransport::async_send(
    const char* interface_name, const char* operation_name, const vbs::rpc::RpcMessageType* request,
    std::function<void(int32_t, vbs::rpc::RpcMessageType*)> func, int32_t expire) {
    std::chrono::nanoseconds nsDuration;
    if (expire != -1) {
        nsDuration = std::chrono::nanoseconds(static_cast<int64_t>(expire) * 1000 * 1000);
    } else {
        nsDuration = std::chrono::nanoseconds::max();
    }
    return async_send(interface_name, operation_name, request, std::move(func), nsDuration);
}

int32_t vbs::rpc::transport::RTPSProxyTransport::fire_forget_send(const char* interface_name,
                                                                  const char* operation_name,
                                                                  const vbs::rpc::RpcMessageType* request) {
    uint32_t seq;
    uint32_t length;
    socket_lock.lock();
    {
        try {
            scdr.reset();
            scdr.jump(32);
            RpcLogDebug(RPC_CLIENT, "interface is " << interface_name << " operation is " << operation_name);
            scdr.serialize(interface_name);
            scdr.serialize(operation_name);
            if (request != NULL) {
                request->serialize(scdr);
            }
            int32_t magic_tail = RPCTAIL_MAGICNUM;
            scdr << 0;          /* server func ret, not used in request */
            scdr << magic_tail; /* msg tail magic num */

            int32_t magic_num = RPCHEAD_MAGICNUM;
            int32_t msg_code = RPC_MSG_FIRE_FORGET;
            seq = Client_Stat_Record.req_num;
            Client_Stat_Record.req_num++;
            uint32_t msg_seq = seq;
            length = (uint32_t)scdr.getSerializedDataLength() - 32;

            scdr.reset();
            scdr << magic_num;
            scdr << msg_code;
            scdr << msg_seq;
            scdr << length;

            RpcLogInfo(RPC_CLIENT, "[Line:" << __LINE__ << "] fire_forget_send: magic " << std::showbase << std::hex
                                            << magic_num << " msgcode " << msg_code << " seq " << msg_seq << " length "
                                            << length);

        } catch (std::exception& ex) {  // LCOV_EXCL_START
            RpcLogError(RPC_CLIENT, ReturnMessage::SERIALIZE_FAILED, "fire forget caught exception: " << ex.what());
            socket_lock.unlock();
            return vbs::rpc::ReturnMessage::SERIALIZE_FAILED;
        }  // LCOV_EXCL_STOP

        char* buffer = serializeBuffer.getBuffer();

        if (connect_flag) {
            std::unique_lock<std::mutex> lockWait(Sync_OverTime_Stat.mutexWait);

            if (Sync_OverTime_Stat.useflag == WaitFlag::INUSE) {
                RpcLogWarning(RPC_CLIENT, "sync too many requests\n");  // LCOV_EXCL_START
                socket_lock.unlock();
                return vbs::rpc::ReturnMessage::OUT_OF_RESOURCES;
            }  // LCOV_EXCL_STOP

            Sync_OverTime_Stat.useflag = WaitFlag::INUSE;
            Sync_OverTime_Stat.seqnum = seq;

            if (send(buffer, (length + 32))) {
                Sync_OverTime_Stat.useflag = WaitFlag::UNUSED;
                Sync_OverTime_Stat.seqnum = 0;
                Client_Stat_Record.req_success_num++;
                socket_lock.unlock();
            } else {
                Sync_OverTime_Stat.useflag = WaitFlag::UNUSED;  // LCOV_EXCL_START
                Sync_OverTime_Stat.seqnum = 0;
                Client_Stat_Record.req_fail_num++;
                socket_lock.unlock();
                return vbs::rpc::ReturnMessage::SEND_FAILED;
            }  // LCOV_EXCL_STOP
        } else {
            Client_Stat_Record.req_fail_num++;
            scdr.reset();
            socket_lock.unlock();
            RpcLogWarning(RPC_CLIENT, "ERROR: sync send err because remote server not match: "
                                          << "serverTopic: " << serviceTopicName << "clientTopic: " << proxyTopicName);
            return vbs::rpc::ReturnMessage::SERVER_NOT_FOUND;
        }
    }
    return vbs::rpc::ReturnMessage::OK;
}

int32_t vbs::rpc::transport::RTPSProxyTransport::event_register(
    const char* interface_name, const char* operation_name,
    std::function<void(int32_t, vbs::rpc::RpcMessageType*)> func) {
    std::string m_interface_name = interface_name;
    std::string m_operation_name = operation_name;
    std::string event_name = m_interface_name + m_operation_name;
    uint32_t seq;
    uint32_t length;
    bool is_register = (func != nullptr) ? true : false;

    std::unique_lock<std::mutex> lock(sync_thread_lock);
    socket_lock.lock();
    {
        try {
            scdr.reset();
            scdr.jump(32);
            RpcLogDebug(RPC_CLIENT, "interface is " << interface_name << " operation is " << operation_name);
            scdr.serialize(interface_name);
            scdr.serialize(operation_name);

            int32_t magic_tail = RPCTAIL_MAGICNUM;
            scdr << 0;          /* server func ret, not used in request */
            scdr << magic_tail; /* msg tail magic num */

            int32_t magic_num = RPCHEAD_MAGICNUM;
            int32_t msg_code = is_register ? RPC_MSG_EVENT : RPC_MSG_EVENT_RESET;
            seq = Client_Stat_Record.req_num;
            Client_Stat_Record.req_num++;
            uint32_t msg_seq = seq;
            length = (uint32_t)scdr.getSerializedDataLength() - 32;

            scdr.reset();
            scdr << magic_num;
            scdr << msg_code;
            scdr << msg_seq;
            scdr << length;

            RpcLogInfo(RPC_CLIENT, "client register/unregister event, msg_type: " << msg_code
                                                                                  << ", interface: " << interface_name
                                                                                  << ", operation: " << operation_name);
        } catch (std::exception& ex) {  // LCOV_EXCL_START
            RpcLogError(RPC_CLIENT, ReturnMessage::SERIALIZE_FAILED, "event register caught exception: " << ex.what());
            socket_lock.unlock();
            return vbs::rpc::ReturnMessage::SERIALIZE_FAILED;
        }  // LCOV_EXCL_STOP

        char* buffer = serializeBuffer.getBuffer();

        if (connect_flag) {
            std::unique_lock<std::mutex> lockWait(Sync_OverTime_Stat.mutexWait);

            if (Sync_OverTime_Stat.useflag == WaitFlag::INUSE) {
                RpcLogWarning(RPC_CLIENT, "sync too many requests\n");
                socket_lock.unlock();
                return vbs::rpc::ReturnMessage::OUT_OF_RESOURCES;
            }

            Sync_OverTime_Stat.useflag = WaitFlag::INUSE;
            Sync_OverTime_Stat.seqnum = seq;

            if (send(buffer, (length + 32))) {
                Client_Stat_Record.req_success_num++;
                socket_lock.unlock();
            } else {
                Sync_OverTime_Stat.useflag = WaitFlag::UNUSED;  // LCOV_EXCL_START
                Sync_OverTime_Stat.seqnum = 0;
                Client_Stat_Record.req_fail_num++;
                socket_lock.unlock();
                return vbs::rpc::ReturnMessage::SEND_FAILED;
            }  // LCOV_EXCL_STOP

            std::cv_status cvsts;
            std::chrono::nanoseconds expire(1000000000);
            cvsts = Sync_OverTime_Stat.condWait.wait_for(lockWait, expire);

            if (cvsts == std::cv_status::timeout) {
                Sync_OverTime_Stat.useflag = WaitFlag::UNUSED;  // LCOV_EXCL_START
                Sync_OverTime_Stat.seqnum = 0;
                if (heartbeat_flag > m_proxyMB->m_heartbeat_threshold_count) {
                    RpcLogWarning(RPC_CLIENT, "remote server is not responding");
                    return vbs::rpc::ReturnMessage::SERVER_NOT_RESPONDING;
                } else {
                    RpcLogWarning(RPC_CLIENT, "client register/unregister event timeout, interface: "
                                                  << interface_name << ", operation: " << operation_name);
                    return vbs::rpc::ReturnMessage::TIMEOUT;
                }  // LCOV_EXCL_STOP
            } else if (Sync_OverTime_Stat.useflag == WaitFlag::INUSE) {
                int32_t code = msg_head.msg_type;
                int32_t usr_ret = vbs::rpc::ReturnMessage::UNKNOWN;
                size_t responseBufferUse = rpc_message_size;
                char* responsebuf = rpc_message;
                recv_lock.unlock();

                if (rpc_message_size == msg_head.body_len) {
                    if (responseBufferUse > 0) {
                        vbsutil::ecdr::FastBuffer cdrBuffer(responsebuf, responseBufferUse);
                        vbsutil::ecdr::Cdr dcdr(cdrBuffer);

                        if (code == RPC_MSG_EVENT_ACK) {
                            std::string interface_name_r, operation_name_r;
                            try {
                                dcdr.deserialize(interface_name_r);
                                dcdr.deserialize(operation_name_r);
                            } catch (const std::exception& ex) {  // LCOV_EXCL_START
                                RpcLogError(RPC_CLIENT, ReturnMessage::DESERIALIZE_FAILED,
                                            "sync send get interface&operation name caught exception: " << ex.what());
                            }  // LCOV_EXCL_STOP

                            // find dcdr class
                            if (interface_name_r.compare(interface_name) == 0 &&
                                operation_name_r.compare(operation_name) == 0) {

                                try {
                                    int32_t server_func_ret;
                                    uint32_t msg_tail;
                                    dcdr >> server_func_ret;
                                    dcdr >> msg_tail;
                                    usr_ret = server_func_ret;

                                    if (msg_tail != RPCTAIL_MAGICNUM) {
                                        RpcLogWarning(RPC_CLIENT,
                                                      "remote msg tail err tail is: "
                                                          << std::to_string(msg_tail) << " local msg tail is"
                                                          << std::to_string(RPCTAIL_MAGICNUM));  // LCOV_EXCL_LINE
                                    }
                                } catch (...) {  // LCOV_EXCL_START
                                    RpcLogInfo(RPC_CLIENT, "remote rpc server dose not support msg tail");
                                }  // LCOV_EXCL_STOP
                                Client_Stat_Record.rep_success_num++;
                            } else {
                                Client_Stat_Record.rep_fail_num++;  // LCOV_EXCL_START
                                RpcLogWarning(RPC_CLIENT, "ERROR: Bad reply, reply to other operation");
                                usr_ret = vbs::rpc::ReturnMessage::MESSAGE_ERROR;  // LCOV_EXCL_STOP
                            }
                        } else if (code == RPC_MSG_FAIL) {
                            Client_Stat_Record.rep_fail_num++;
                            int32_t err_return;
                            std::string errormsg;
                            try {
                                dcdr.deserialize(err_return);
                                dcdr.deserialize(errormsg);
                                RpcLogInfo(RPC_CLIENT, "server return : " << err_return << " err: " << errormsg.data());
                            } catch (const std::exception& ex) {  // LCOV_EXCL_START
                                RpcLogError(RPC_CLIENT, ReturnMessage::DESERIALIZE_FAILED,
                                            "sync send code -1 caught exception: " << ex.what());
                                err_return = vbs::rpc::ReturnMessage::DESERIALIZE_FAILED;
                            }  // LCOV_EXCL_STOP
                            usr_ret = err_return;
                        } else {
                            Client_Stat_Record.rep_fail_num++;  // LCOV_EXCL_START
                            RpcLogWarning(RPC_CLIENT, "ERROR: CDR message is not a reply or error message");
                            usr_ret = vbs::rpc::ReturnMessage::MESSAGE_ERROR;  // LCOV_EXCL_STOP
                        }
                    }
                } else {
                    RpcLogWarning(
                        RPC_CLIENT,
                        "ERROR: sync receive err because msg size not equal msghead bodylength "  // LCOV_EXCL_START
                            << "msg_size is: " << rpc_message_size << "msg_head body length is: " << msg_head.body_len);
                    usr_ret = vbs::rpc::ReturnMessage::CLIENT_INTERNAL_ERROR;  // LCOV_EXCL_STOP
                }
                Sync_OverTime_Stat.useflag = WaitFlag::UNUSED;
                Sync_OverTime_Stat.seqnum = 0;

                if (is_register) {
                    registerCallback(event_name, std::move(func));
                } else {
                    unregisterCallback(event_name);
                }

                return usr_ret;
            }
        } else {
            Client_Stat_Record.req_fail_num++;
            scdr.reset();
            socket_lock.unlock();
            RpcLogWarning(RPC_CLIENT, "ERROR: sync send err because remote server not match: "
                                          << "serverTopic: " << serviceTopicName << "clientTopic: " << proxyTopicName);
            return vbs::rpc::ReturnMessage::SERVER_NOT_FOUND;
        }
    }

    return vbs::rpc::ReturnMessage::OK;  // LCOV_EXCL_LINE
}

void vbs::rpc::transport::RTPSProxyTransport::heartbeat(int32_t interval, int32_t threshold_count) {
    std::chrono::seconds expire(interval);

    while (1) {
        std::unique_lock<std::mutex> lockWait(Heartbeat_OverTime_Stat.mutexWait);
        if (delete_flag == true) {
            break;
        }
        std::cv_status cvsts = Heartbeat_OverTime_Stat.condWait.wait_for(lockWait, expire);

        if (cvsts == std::cv_status::timeout) {
            if (heartbeat_flag > threshold_count) {
                RpcLogDebug(RPC_CLIENT, "heartbeat failed: " << heartbeat_flag
                                                             << " times no heartbeat response");  // LCOV_EXCL_LINE
            }
            heartbeat_flag++;
            RpcLogInfo(RPC_CLIENT, "send heartbeat and heartbeat_flag is: " << heartbeat_flag);

            uint32_t seq;
            uint32_t length;
            socket_lock.lock();
            {
                try {
                    scdr.reset();
                    scdr.jump(32);
                    int32_t magic_tail = RPCTAIL_MAGICNUM;
                    scdr << 0;          /* server func ret, not used in request */
                    scdr << magic_tail; /* msg tail magic num */

                    int32_t magic_num = RPCHEAD_MAGICNUM;
                    int32_t msg_code = RPC_MSG_HEARTBEAT;
                    uint32_t msg_seq = 0;
                    seq = Client_Stat_Record.req_num;
                    Client_Stat_Record.req_num++;
                    length = (uint32_t)scdr.getSerializedDataLength() - 32;

                    scdr.reset();
                    scdr << magic_num;
                    scdr << msg_code;
                    scdr << msg_seq;
                    scdr << length;
                } catch (std::exception& ex) {  // LCOV_EXCL_START
                    RpcLogError(RPC_CLIENT, ReturnMessage::SERIALIZE_FAILED,
                                "heartbeat caught exception: " << ex.what());
                    socket_lock.unlock();
                    continue;
                }  // LCOV_EXCL_STOP

                char* buffer = serializeBuffer.getBuffer();

                if (connect_flag) {
                    if (Heartbeat_OverTime_Stat.useflag == WaitFlag::INUSE) {
                        RpcLogWarning(RPC_CLIENT, "heartbeat sync send too many requests\n");  // LCOV_EXCL_START
                        socket_lock.unlock();
                        continue;
                    }  // LCOV_EXCL_STOP

                    Heartbeat_OverTime_Stat.useflag = WaitFlag::INUSE;
                    Heartbeat_OverTime_Stat.seqnum = seq;

                    if (send(buffer, (length + 32))) {
                        Heartbeat_OverTime_Stat.useflag = WaitFlag::UNUSED;
                        Heartbeat_OverTime_Stat.seqnum = 0;
                        Client_Stat_Record.req_success_num++;
                        socket_lock.unlock();
                    } else {
                        Heartbeat_OverTime_Stat.useflag = WaitFlag::UNUSED;  // LCOV_EXCL_START
                        Heartbeat_OverTime_Stat.seqnum = 0;
                        Client_Stat_Record.req_fail_num++;
                        socket_lock.unlock();
                        RpcLogWarning(RPC_CLIENT, "heartbeat send fail\n");
                    }  // LCOV_EXCL_STOP
                } else {
                    Client_Stat_Record.req_fail_num++;  // LCOV_EXCL_START
                    scdr.reset();
                    socket_lock.unlock();
                    RpcLogWarning(RPC_CLIENT, "heartbeat server not found\n");
                }  // LCOV_EXCL_STOP
            }
        } else {
            if (delete_flag == true) {
                return;
            }
        }
    }
}

/* call this func must in socket lock */
void vbs::rpc::transport::RTPSProxyTransport::clean_async() {
    for (int32_t i = 0; i < 10; i++) {
        if (OverTime_Stat[i].useflag == WaitFlag::INUSE) {
            std::unique_lock<std::mutex> lockWait(OverTime_Stat[i].mutexWait);  // LCOV_EXCL_START
            OverTime_Stat[i].condWait.notify_one();
            lockWait.unlock();
        }  // LCOV_EXCL_STOP
    }
}

/* call this func must in socket lock */
void vbs::rpc::transport::RTPSProxyTransport::clean_sync() {
    std::unique_lock<std::mutex> lockWait(Sync_OverTime_Stat.mutexWait);
    if (Sync_OverTime_Stat.useflag == WaitFlag::INUSE) {
        Sync_OverTime_Stat.useflag = WaitFlag::UNUSED;  // LCOV_EXCL_START
        Sync_OverTime_Stat.condWait.notify_one();
    }  // LCOV_EXCL_STOP
    lockWait.unlock();
}

void vbs::rpc::transport::RTPSProxyTransport::client_offline(const char* interface_name) {
    std::string m_interface_name = interface_name;
    uint32_t length;

    socket_lock.lock();
    {
        try {
            scdr.reset();
            scdr.jump(32);
            RpcLogInfo(RPC_CLIENT, "client offline interface is " << interface_name);
            scdr.serialize(interface_name);

            int32_t magic_tail = RPCTAIL_MAGICNUM;
            scdr << 0;          /* server func ret, not used in request */
            scdr << magic_tail; /* msg tail magic num */

            int32_t magic_num = RPCHEAD_MAGICNUM;
            int32_t msg_code = RPC_MSG_OFFLINE;
            uint32_t msg_seq = 0;
            length = (uint32_t)scdr.getSerializedDataLength() - 32;

            scdr.reset();
            scdr << magic_num;
            scdr << msg_code;
            scdr << msg_seq;
            scdr << length;

            RpcLogInfo(RPC_CLIENT, "[Line:" << __LINE__ << "] handle_recv: magic " << std::showbase << std::hex
                                            << magic_num << " msgcode " << msg_code << " seq " << msg_seq << " length "
                                            << length);
        } catch (std::exception& ex) {  // LCOV_EXCL_START
            RpcLogError(RPC_CLIENT, ReturnMessage::SERIALIZE_FAILED, "event register caught exception: " << ex.what());
            socket_lock.unlock();
            return;  // LCOV_EXCL_STOP
        }

        char* buffer = serializeBuffer.getBuffer();

        if (connect_flag) {
            std::unique_lock<std::mutex> lockWait(Sync_OverTime_Stat.mutexWait);

            if (Sync_OverTime_Stat.useflag == WaitFlag::INUSE) {
                RpcLogWarning(RPC_CLIENT, "sync too many requests\n");  // LCOV_EXCL_START
                socket_lock.unlock();
                return;
            }  // LCOV_EXCL_STOP

            if (send(buffer, (length + 32))) {
                Sync_OverTime_Stat.useflag = WaitFlag::UNUSED;
                Sync_OverTime_Stat.seqnum = 0;
                socket_lock.unlock();
            } else {
                Sync_OverTime_Stat.useflag = WaitFlag::UNUSED;  // LCOV_EXCL_START
                Sync_OverTime_Stat.seqnum = 0;
                socket_lock.unlock();
                return;  // LCOV_EXCL_STOP
            }
        } else {
            scdr.reset();
            socket_lock.unlock();
            return;
        }
    }

    return;
}
