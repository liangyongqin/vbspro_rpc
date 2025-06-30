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
#include <transports/UDSProxyTransport.h>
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

#include <transport/TransportFactory.hpp>
#include <transport/UDSStreamTransportDescriptor.h>
#include <transport/MessageReceiverInterface.h>

namespace vbs {
namespace rpc {
namespace transport {

class UDSTransportSender {
 public:
    void set_transport(UDSProxyTransport* in_transport) { m_udsTransport = in_transport; }

    void set_transport_name(std::string name) { m_transportName_ = std::move(name); }

    void set_transport_factory(std::shared_ptr<vbs::transport::TransportFactory> transportFactory) {
        m_transportFactory = std::move(transportFactory);
    }

    bool Message_send(unsigned char* data, uint32_t dataLength, const Locator_t& destination_locator) {
        return m_transportFactory->Send(m_transportName_, data, dataLength, destination_locator);
    }

 private:
    UDSProxyTransport* m_udsTransport = nullptr;
    std::string m_transportName_;
    std::shared_ptr<vbs::transport::TransportFactory> m_transportFactory;
};

class UDSTransportReceiver : public ::vbs::transport::MessageReceiverInterface {
 public:
    std::string recv_buf;
    /**
     * Process a new message.
     * @param [in] data Pointer to the message
     * @param [in] size  message length
     * @param [in] source_locator Locator indicating the sending address.
     * @param [in] reception_locator Locator indicating the listening address.
     */
    virtual void processMsg(const unsigned char* data, const uint32_t size, const Locator_t& reception_locator,
                            const Locator_t& source_locator) override {
        (void)reception_locator;
        (void)source_locator;
        m_udsTransport->recv_lock.lock();
        // Take data
        if (data != nullptr && size > 0) {
            recv_buf.assign(reinterpret_cast<const char*>(data), size);
            m_udsTransport->handle_recv(recv_buf.c_str(), recv_buf.length());
        }
    }

    /**
     * @brief Handles the event when a connection is disconnected.
     *
     * @param local_locator Locator of the local endpoint.
     * @param remote_locator Locator of the remote endpoint.
     */
    virtual void processDisconnected(const Locator_t& local_locator, const Locator_t& remote_locator) override {
        (void)local_locator;
        (void)remote_locator;
        // if (m_udsTransport->connect_flag == 1)
        {
            m_udsTransport->connect_fail();
            m_udsTransport->socket_lock.lock();
            if (m_udsTransport->delete_flag != true) {
                m_udsTransport->getStrategy().schedule([this]() { m_udsTransport->deleteandReconnect(); });
            }
            m_udsTransport->socket_lock.unlock();
        }
    }

    /**
     * @brief Handles the event when a connection is accepted.
     *
     * @param local_locator Locator of the local endpoint.
     * @param remote_locator Locator of the remote endpoint.
     */
    // LCOV_EXCL_START
    virtual void processAccepted(const Locator_t& local_locator, const Locator_t& remote_locator) override {
        (void)local_locator;
        (void)remote_locator;
    }
    // LCOV_EXCL_STOP

    void set_transport(UDSProxyTransport* in_transport) { m_udsTransport = in_transport; }

    void set_transport_name(std::string name) { m_transportName_ = std::move(name); }

    std::string& get_transport_name() { return m_transportName_; }

    void set_transport_factory(std::shared_ptr<vbs::transport::TransportFactory> transportFactory) {
        m_transportFactory = std::move(transportFactory);
    }

    std::shared_ptr<vbs::transport::TransportFactory>& get_transport_factory() { return m_transportFactory; }

 private:
    UDSProxyTransport* m_udsTransport = nullptr;
    std::string m_transportName_;
    std::shared_ptr<vbs::transport::TransportFactory> m_transportFactory;
};

class UDSProxyTransportHandler {
 public:
    UDSProxyTransportHandler() : rtcp_header_(0xfb709394, 32, 12), sender_endpoint(NULL), receiver_endpoint(NULL) {}

    ~UDSProxyTransportHandler() {
        if (pReceiver) {
            pReceiver->disable();
            if (receiver_endpoint != NULL) {
                pReceiver->UnregisterReceiver(receiver_endpoint);
            }
            m_transportFactory->CleanSendResource(m_transportName_, m_serverLocator);
        }
        if (sender_endpoint != NULL) {
            delete sender_endpoint;
        }
        if (receiver_endpoint != NULL) {
            delete receiver_endpoint;
        }
        bool bUnRegistered = m_transportFactory->UnregisterTransport(m_transportName_, descriptor.get_type());
        if (!bUnRegistered) {
            RpcLogError(RPC_PROXY, ReturnMessage::TRANSPORT_ERROR,
                        " transport factory UnRegister transport faild, transport name is: "
                            << m_transportName_);  // LCOV_EXCL_LINE
        }
    }

    bool createReceiverResources(Locator_t& locator) {

        if (!m_transportFactory) {
            return false;
        }

        uint32_t max_receiver_buffer_size = std::numeric_limits<uint32_t>::max();
        bool already_open;
        pReceiver = m_transportFactory->BuildReceiverResources(m_transportName_, locator, max_receiver_buffer_size,
                                                               already_open);

        if (pReceiver) {
            pReceiver->RegisterReceiver(receiver_endpoint);
        } else {
            return false;
        }

        return true;
    }

    void deleteTransportResources() {
        try {
            /* server断开后client重连需要重建资源 */
            if (pReceiver) {
                pReceiver->disable();
                pReceiver->UnregisterReceiver(receiver_endpoint);
                m_transportFactory->CleanSendResource(m_transportName_, m_serverLocator);
            } else {
                m_transportFactory->CleanSendResource(m_transportName_, m_serverLocator);  // LCOV_EXCL_LINE
            }
        } catch (const std::system_error& ex) {  // LCOV_EXCL_START
            RpcLogError(RPC_PROXY, ReturnMessage::TRANSPORT_ERROR,
                        "deleteTransportResources catch exception: " << ex.what());
        }  // LCOV_EXCL_STOP
    }

    /* 等效于tcp socket connect，连接成功返回true，失败返回false */
    bool createSenderResources(const Locator_t& remote_locator, Locator_t& local_locator) {
        return m_transportFactory->BuildSendResources(m_transportName_, remote_locator, local_locator);
    }

    bool init(const std::string& transportname, vbs::rpc::transport::UDSProxyTransport* in_transport) {
        /* 初始化资源 */
        {
            m_transportName_ = transportname + "Client";
            path_s_ = "/tmp/" + transportname;
            path_c_ = "/tmp/" + transportname + vbs::rpc::to_hex_string(vbs::rpc::get_process_id() & 0xFFFFFF);
            /* 创建factory */
            m_transportFactory = ::vbs::transport::TransportFactory::get_instance();
            if (m_transportFactory == nullptr) {
                RpcLogError(RPC_PROXY, ReturnMessage::TRANSPORT_ERROR,
                            "The transport Factory instance is not correctly initialized");  // LCOV_EXCL_START
                return false;
            }  // LCOV_EXCL_STOP

            /* 创建sender与receiver */
            sender_endpoint = new UDSTransportSender();
            receiver_endpoint = new UDSTransportReceiver();
            receiver_endpoint->set_transport(in_transport);
            receiver_endpoint->set_transport_name(m_transportName_);
            receiver_endpoint->set_transport_factory(m_transportFactory);
            sender_endpoint->set_transport(in_transport);
            sender_endpoint->set_transport_name(m_transportName_);
            sender_endpoint->set_transport_factory(m_transportFactory);

            /* 配置locator */
            m_serverLocator.kind = LOCATOR_KIND_UDS_STREAM;
            std::memset(m_serverLocator.address, 0, LOCATOR_ADDRESS_MAX_LEN);
            std::snprintf(reinterpret_cast<char*>(m_serverLocator.address), sizeof(m_serverLocator.address), "%s",
                          path_s_.c_str());

            m_localLocator.kind = LOCATOR_KIND_UDS_STREAM;
            std::memset(m_localLocator.address, 0, LOCATOR_ADDRESS_MAX_LEN);
            std::snprintf(reinterpret_cast<char*>(m_localLocator.address), sizeof(m_localLocator.address), "%s",
                          path_c_.c_str());
        }
        /* 创建收发资源 */
        try {
            bool bRegistered = false;
            /* 配置rpc tcp接收消息头 */
            descriptor.set_rtcp_header(rtcp_header_);
            /* 注册transport name关系 */
            bRegistered = m_transportFactory->RegisterTransport(m_transportName_, &descriptor);
            if (!bRegistered) {
                RpcLogError(RPC_PROXY, ReturnMessage::TRANSPORT_ERROR,
                            "The transport Factory Register transport faild transport_name_is: " << m_transportName_);
                return false;
            }
            //client 创建发包资源配置server的locator
            if (!createSenderResources(m_serverLocator, m_localLocator)) {
                RpcLogError(
                    RPC_PROXY, ReturnMessage::TRANSPORT_ERROR,
                    "create sender resources faild path_server is: " << path_s_ << "path_client is: " << path_c_);
                in_transport->connect_fail();
                return true;
            } else {
                /* 创建sender成功连接后，才可创建接收资源配置本机地址，port为0 */
                if (!createReceiverResources(m_localLocator)) {
                    RpcLogError(RPC_PROXY, ReturnMessage::TRANSPORT_ERROR,
                                "create sender resources faild path_server is: " << path_s_ << "path_client is: "
                                                                                 << path_c_);  // LCOV_EXCL_START
                    m_transportFactory->CleanSendResource(m_transportName_, m_serverLocator);
                    in_transport->connect_fail();  // LCOV_EXCL_STOP
                    return false;
                }
            }
            in_transport->connect_success();
        } catch (const std::system_error& ex) {  // LCOV_EXCL_START
            RpcLogError(RPC_PROXY, ReturnMessage::TRANSPORT_ERROR,
                        "UDSProxyTransportHandler init catch exception: " << ex.what());
            return false;
        }  // LCOV_EXCL_STOP

        return true;
    }

    std::string m_transportName_;
    std::string path_s_;
    std::string path_c_;
    Locator_t m_serverLocator;
    Locator_t m_localLocator;
    std::shared_ptr<::vbs::transport::TransportFactory> m_transportFactory;
    ::vbs::transport::UDSStreamTransportDescriptor descriptor;
    ::vbs::transport::RTCPHeader rtcp_header_;

    std::shared_ptr<::vbs::transport::ReceiverResource> pReceiver;
    UDSTransportSender* sender_endpoint;
    UDSTransportReceiver* receiver_endpoint;
};

}  // namespace transport
}  // namespace rpc
}  // namespace vbs

vbs::rpc::transport::UDSProxyTransport::UDSProxyTransport(const std::string& transportname) {
    connect_flag = 0;
    delete_flag = false;
    m_transportName_ = transportname;
    m_handlerInfo = new vbs::rpc::transport::UDSProxyTransportHandler();

    connect_fail();
    (void)m_handlerInfo->init(transportname, this);
}

vbs::rpc::transport::UDSProxyTransport::~UDSProxyTransport() {
    if (m_handlerInfo != NULL) {
        delete m_handlerInfo;
    }

    m_proxyMB->clearClassRegistry();
}

bool vbs::rpc::transport::UDSProxyTransport::initconnect() {
    run_task_queue();
    return true;
}

bool vbs::rpc::transport::UDSProxyTransport::connect() {
    if (connect_flag == 0) {
        try {
            //client 创建发包资源配置server的locator
            if (!(m_handlerInfo->createSenderResources(m_handlerInfo->m_serverLocator,
                                                       m_handlerInfo->m_localLocator))) {
                RpcLogErrorKeyT(RPC_PROXY, vbs::rpc::ReturnMessage::TRANSPORT_ERROR, "RPC_PROXY_TRANSPORT",
                                "create sender resources faild transport_name_is: " << m_transportName_);
                return false;
            } else {
                /* 创建sender成功连接后，才可创建接收资源配置本机地址，port为0 */
                if (!(m_handlerInfo->createReceiverResources(m_handlerInfo->m_localLocator))) {
                    RpcLogErrorKeyT(RPC_PROXY, vbs::rpc::ReturnMessage::TRANSPORT_ERROR,
                                    "RPC_PROXY_TRANSPORT",  // LCOV_EXCL_START
                                    "create sender resources faild transport_name_is: " << m_transportName_);
                    m_handlerInfo->m_transportFactory->CleanSendResource(m_transportName_,
                                                                         m_handlerInfo->m_serverLocator);
                    return false;
                }  // LCOV_EXCL_STOP
                connect_success();
                return true;
            }
        } catch (const std::system_error& ex) {  // LCOV_EXCL_START
            RpcLogError(RPC_PROXY, ReturnMessage::TRANSPORT_ERROR, "connect function catch exception: " << ex.what());
            return false;
        }  // LCOV_EXCL_STOP
    } else {
        return true;
    }
    return true;
}

bool vbs::rpc::transport::UDSProxyTransport::send(const void* const buffer, const size_t bufferSize) {
    if (buffer != NULL) {
        /* UDS发送接口buffer为非const，实际并不会修改内容 */
        uint8_t* charBuffer = const_cast<uint8_t*>(static_cast<const uint8_t*>(buffer));
        bool ret = m_handlerInfo->sender_endpoint->Message_send(charBuffer, bufferSize, m_handlerInfo->m_serverLocator);
        return ret;
    } else {
        RpcLogError(RPC_PROXY, ReturnMessage::BAD_PARAMETER, "data is null");  // LCOV_EXCL_LINE
    }

    return false;
}

// dataToRead == 0 -> es bloqueante
// 0 OK
// 1 Connection close
// -1 ERROR
// LCOV_EXCL_START
int32_t vbs::rpc::transport::UDSProxyTransport::receive(void* buffer, const size_t bufferSize, size_t& dataToRead) {
    (void)buffer;
    (void)bufferSize;
    (void)dataToRead;

    return -1;
}  // LCOV_EXCL_STOP

void vbs::rpc::transport::UDSProxyTransport::close_sockfd() {
    //NOT UNNECESSARY
}

void vbs::rpc::transport::UDSProxyTransport::shutdown() {
    //NOT UNNECESSARY
}

bool vbs::rpc::transport::UDSProxyTransport::reconnect() {
    while (1) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        socket_lock.lock();
        recv_lock.lock();
        if (delete_flag == true) {
            recv_lock.unlock();
            socket_lock.unlock();
            return false;
        }
        if (connect()) {
            close_flag = false;
            recv_lock.unlock();
            socket_lock.unlock();
            break;
        }
        recv_lock.unlock();
        socket_lock.unlock();
    }

    return true;
}

void vbs::rpc::transport::UDSProxyTransport::deleteandReconnect() {
    socket_lock.lock();
    if (delete_flag == true) {
        socket_lock.unlock();
        return;
    }
    m_handlerInfo->deleteTransportResources();
    socket_lock.unlock();
    reconnect();
}

void vbs::rpc::transport::UDSProxyTransport::handle_recv() {
    //NOT UNNECESSARY
}

void vbs::rpc::transport::UDSProxyTransport::handle_recv(const char* recv_buf, size_t recv_size) {
    int retCode = 0;

    /* deal rpc msg */
    {
        size_t responseBufferUse = MSG_HEADER_SIZE;
        rpc_message = const_cast<char*>(recv_buf + MSG_HEADER_SIZE);
        rpc_message_size = recv_size - MSG_HEADER_SIZE;
        char* responsebuf = const_cast<char*>(recv_buf);
        // recv_lock.lock();
        vbsutil::ecdr::FastBuffer cdrBuffer(responsebuf, responseBufferUse);
        vbsutil::ecdr::Cdr dcdr(cdrBuffer);

        RpcLogInfo(RPC_PROXY, "[Line:" << __LINE__ << "] handle_recv: magic " << std::showbase << std::hex
                                       << msg_head.magic_num << "; msgcode " << msg_head.msg_type << "; seq "
                                       << msg_head.sn << "; length " << msg_head.body_len);
        if (retCode == 0 && responseBufferUse >= 32) {
            // heartbeat_flag = 0;
            try {
                msg_head.deserialize(dcdr);
            } catch (const std::exception& ex) {  // LCOV_EXCL_START
                RpcLogError(RPC_PROXY, ReturnMessage::DESERIALIZE_FAILED,
                            "handle recv deserialize msg head caught exception: " << ex.what());
            }  // LCOV_EXCL_STOP

            RpcLogInfo(RPC_PROXY, "[Line:" << __LINE__ << "] handle_recv: magic " << std::showbase << std::hex
                                           << msg_head.magic_num << "; msgcode " << msg_head.msg_type << "; seq "
                                           << msg_head.sn << "; length " << msg_head.body_len);
            if (msg_head.magic_num == RPCHEAD_MAGICNUM) {
                if ((msg_head.msg_type == RPC_MSG_NORM_RES) || (msg_head.msg_type == RPC_MSG_EVENT_ACK)) {
                    RpcLogInfo(RPC_PROXY, "[Line:" << __LINE__ << "] handle_recv: useflag " << std::showbase << std::hex
                                                   << static_cast<int32_t>(Sync_OverTime_Stat.useflag) << " msgseq "
                                                   << msg_head.sn << " overtimeseq " << Sync_OverTime_Stat.seqnum);
                    std::unique_lock<std::mutex> lockWait(Sync_OverTime_Stat.mutexWait);
                    if ((WaitFlag::INUSE == Sync_OverTime_Stat.useflag) &&
                        (msg_head.sn == (uint32_t)Sync_OverTime_Stat.seqnum)) {
                        Sync_OverTime_Stat.recv_pkt = true;
                        Sync_OverTime_Stat.condWait.notify_one();
                        lockWait.unlock();
                    } else {
                        lockWait.unlock();
                        recv_lock.unlock();

                        Client_Stat_Record.rep_fail_num++;
                        RpcLogInfo(RPC_PROXY, "handle recv err: sync overtime reply msg");
                    }
                } else if ((msg_head.msg_type == RPC_MSG_STREAM_RES) || (msg_head.msg_type == RPC_MSG_STREAM_STOP)) {
                    // execute task immediately
                    auto ret = get_task_queue()->executeTaskImmediately(msg_head.sn, vbs::rpc::ReturnMessage::OK);
                    if (ret == false) {
                        RpcLogError(RPC_PROXY, vbs::rpc::ReturnMessage::TIMEOUT,
                                    "handle recv err: err return but timeout reply msg");
                        recv_lock.unlock();

                        Client_Stat_Record.rep_fail_num++;
                        RpcLogError(RPC_PROXY, vbs::rpc::ReturnMessage::TIMEOUT,
                                    "handle recv err: err return but timeout reply msg");
                    }
                } else if (msg_head.msg_type == RPC_MSG_FAIL) {
                    // seq find cond
                    std::unique_lock<std::mutex> lockWaitsync(Sync_OverTime_Stat.mutexWait);
                    if ((WaitFlag::INUSE == Sync_OverTime_Stat.useflag) &&
                        (msg_head.sn == (uint32_t)Sync_OverTime_Stat.seqnum)) {
                        Sync_OverTime_Stat.recv_pkt = true;
                        Sync_OverTime_Stat.condWait.notify_one();
                        lockWaitsync.unlock();
                    } else {
                        auto ret = get_task_queue()->executeTaskImmediately(msg_head.sn, RPC_MSG_FAIL);
                        lockWaitsync.unlock();
                        if (ret == false) {
                            RpcLogError(RPC_PROXY, vbs::rpc::ReturnMessage::TIMEOUT,
                                        "handle recv err: err return but timeout reply msg");
                            recv_lock.unlock();

                            Client_Stat_Record.rep_fail_num++;
                            RpcLogError(RPC_PROXY, vbs::rpc::ReturnMessage::TIMEOUT,
                                        "handle recv err: err return but timeout reply msg");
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
                                RpcLogError(RPC_PROXY, ReturnMessage::DESERIALIZE_FAILED,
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
                        RpcLogInfo(RPC_PROXY, "handle recv: receive heartbeat msg msg_type: "
                                                  << msg_head.msg_type << "heartbeat_flag is: " << heartbeat_flag);
                    } else {
                        recv_lock.unlock();
                        Client_Stat_Record.rep_fail_num++;
                        RpcLogError(RPC_PROXY, ReturnMessage::MESSAGE_ERROR,
                                    "handle recv err: err receive heartbeat msg msg_size is: "
                                        << msg_head.body_len << "heartbeat_flag is: " << heartbeat_flag);
                    }
                } else {
                    recv_lock.unlock();

                    Client_Stat_Record.rep_fail_num++;
                    RpcLogError(RPC_PROXY, ReturnMessage::MESSAGE_ERROR,
                                "handle recv err: err reply msg msg_type: " << msg_head.msg_type);
                }

            } else {
                Client_Stat_Record.rep_fail_num++;  // LCOV_EXCL_START
                RpcLogError(RPC_PROXY, ReturnMessage::MESSAGE_ERROR, "handle recv err: not received a cdr message");
                recv_lock.unlock();  // LCOV_EXCL_STOP
            }
        }
    }
}

int32_t vbs::rpc::transport::UDSProxyTransport::sync_send(const char* const interface_name,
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
            RpcLogInfo(RPC_PROXY, "interface is " << interface_name << " operation is " << operation_name);
            scdr.serialize(interface_name);
            scdr.serialize(operation_name);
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

            RpcLogInfo(RPC_PROXY, "[Line:" << __LINE__ << "] handle_recv: magic " << std::showbase << std::hex
                                           << magic_num << " msgcode " << msg_code << " seq " << msg_seq << " length "
                                           << length << " connect flag " << connect_flag);

        } catch (std::exception& ex) {  // LCOV_EXCL_START
            RpcLogError(RPC_PROXY, ReturnMessage::SERIALIZE_FAILED, "sync send caught exception: " << ex.what());
            socket_lock.unlock();
            return vbs::rpc::ReturnMessage::SERIALIZE_FAILED;
        }  // LCOV_EXCL_STOP

        char* buffer = serializeBuffer.getBuffer();

        if (connect_flag) {
            std::unique_lock<std::mutex> lockWait(Sync_OverTime_Stat.mutexWait);

            if (Sync_OverTime_Stat.useflag == WaitFlag::INUSE) {
                RpcLogError(RPC_PROXY, ReturnMessage::OUT_OF_RESOURCES, "sync too many requests\n");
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
                return vbs::rpc::ReturnMessage::SEND_FAILED;  // LCOV_EXCL_STOP
            }

            std::cv_status cvsts;
            if ((expire != std::chrono::nanoseconds::max()) && (expire.count() != static_cast<int64_t>(-1))) {
                cvsts = Sync_OverTime_Stat.condWait.wait_for(lockWait, expire);
            } else {
                Sync_OverTime_Stat.condWait.wait(lockWait);  // LCOV_EXCL_START
                cvsts = std::cv_status::no_timeout;          // LCOV_EXCL_STOP
            }

            if ((cvsts == std::cv_status::timeout) && (Sync_OverTime_Stat.recv_pkt == false)) {
                Sync_OverTime_Stat.useflag = WaitFlag::UNUSED;
                Sync_OverTime_Stat.seqnum = 0;
                if (heartbeat_flag > CLIENT_HEARTBEAT_COUNT) {
                    RpcLogError(RPC_PROXY, ReturnMessage::SERVER_NOT_RESPONDING, "remote server is not responding");
                    return vbs::rpc::ReturnMessage::SERVER_NOT_RESPONDING;
                } else {
                    RpcLogError(RPC_PROXY, ReturnMessage::TIMEOUT, "remote func timeout");
                    return vbs::rpc::ReturnMessage::TIMEOUT;
                }
            } else if (Sync_OverTime_Stat.useflag == WaitFlag::INUSE) {
                int32_t code = msg_head.msg_type;
                int32_t usr_ret = vbs::rpc::ReturnMessage::UNKNOWN;
                size_t responseBufferUse = rpc_message_size;
                char* responsebuf = rpc_message;
                Sync_OverTime_Stat.recv_pkt = false;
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
                                RpcLogError(RPC_PROXY, ReturnMessage::DESERIALIZE_FAILED,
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

                                    if (msg_tail != RPCTAIL_MAGICNUM) {
                                        RpcLogError(RPC_PROXY, ReturnMessage::MESSAGE_ERROR,
                                                    "remote msg tail err tail is: "
                                                        << std::to_string(msg_tail) << " local msg tail is"
                                                        << std::to_string(RPCTAIL_MAGICNUM));  // LCOV_EXCL_LINE
                                    }
                                } catch (...) {  // LCOV_EXCL_START
                                    RpcLogInfo(RPC_PROXY,
                                               "remote rpc server dose not support msg tail");  // LCOV_EXCL_STOP
                                }
                                Client_Stat_Record.rep_success_num++;
                            } else {
                                Client_Stat_Record.rep_fail_num++;  // LCOV_EXCL_START
                                RpcLogError(RPC_PROXY, ReturnMessage::MESSAGE_ERROR,
                                            "ERROR: Bad reply, reply to other operation");
                                usr_ret = vbs::rpc::ReturnMessage::MESSAGE_ERROR;
                            }  // LCOV_EXCL_STOP
                        } else if (code == -1) {
                            Client_Stat_Record.rep_fail_num++;
                            int32_t err_return;
                            std::string errormsg;
                            try {
                                dcdr.deserialize(err_return);
                                dcdr.deserialize(errormsg);
                                RpcLogInfo(RPC_PROXY, "server return : " << err_return << " err: " << errormsg.data());
                            } catch (const std::exception& ex) {  // LCOV_EXCL_START
                                RpcLogError(RPC_PROXY, ReturnMessage::DESERIALIZE_FAILED,
                                            "sync send code -1 caught exception: " << ex.what());
                                err_return = vbs::rpc::ReturnMessage::DESERIALIZE_FAILED;  // LCOV_EXCL_STOP
                            }
                            usr_ret = err_return;
                        } else {
                            Client_Stat_Record.rep_fail_num++;  // LCOV_EXCL_START
                            RpcLogError(RPC_PROXY, ReturnMessage::MESSAGE_ERROR,
                                        "ERROR: CDR message is not a reply or error message");
                            usr_ret = vbs::rpc::ReturnMessage::MESSAGE_ERROR;  // LCOV_EXCL_STOP
                        }
                    }
                } else {
                    RpcLogError(RPC_PROXY, ReturnMessage::CLIENT_INTERNAL_ERROR,
                                "ERROR: sync receive err because receive func return "  // LCOV_EXCL_START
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
            RpcLogError(RPC_PROXY, ReturnMessage::SERVER_NOT_FOUND,
                        "ERROR: uds sync send err because remote server not connected");
            return vbs::rpc::ReturnMessage::SERVER_NOT_FOUND;
        }
    }
    return vbs::rpc::ReturnMessage::OK;  // LCOV_EXCL_LINE
}

int32_t vbs::rpc::transport::UDSProxyTransport::async_send_handle(
    std::string interface_name, std::string operation_name,
    std::function<void(int32_t, vbs::rpc::RpcMessageType*)> func, std::chrono::nanoseconds expire, uint32_t seq,
    char* send_buffer, size_t send_size) {
    int32_t usr_ret = vbs::rpc::ReturnMessage::UNKNOWN;

    bool ret = get_task_queue()->addTaskUnified(interface_name, operation_name, seq, func, expire, this);
    if (!ret) {
        return vbs::rpc::ReturnMessage::NOT_ENABLED;
    }

    RpcLogInfo(RPC_PROXY, "[Line:" << __LINE__ << "] async_send_handle: send buffer size " << std::showbase << std::hex
                                   << send_size << " seqnum " << seq);

    if (send(send_buffer, send_size)) {
        Client_Stat_Record.req_success_num++;
        socket_lock.unlock();
        return vbs::rpc::ReturnMessage::OK;
    } else {
        Client_Stat_Record.req_fail_num++;  // LCOV_EXCL_START
        socket_lock.unlock();
        return vbs::rpc::ReturnMessage::SEND_FAILED;  // LCOV_EXCL_STOP
    }

    return usr_ret;
}

int32_t vbs::rpc::transport::UDSProxyTransport::async_send(const char* interface_name, const char* operation_name,
                                                           const vbs::rpc::RpcMessageType* request,
                                                           std::function<void(int32_t, vbs::rpc::RpcMessageType*)> func,
                                                           std::chrono::nanoseconds expire) {
    socket_lock.lock();
    // Client_Stat_Record.update_mutex.lock();
    auto seq = Client_Stat_Record.async_num;

    Client_Stat_Record.req_num++;
    Client_Stat_Record.async_num = seq + 1;

    uint32_t length = 0;
    try {
        scdr.reset();
        scdr.jump(32);
        RpcLogInfo(RPC_PROXY, "interface is " << interface_name << " operation is " << operation_name);
        scdr.serialize(interface_name);
        scdr.serialize(operation_name);
        if (request != NULL) {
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

        RpcLogInfo(RPC_PROXY, "[Line:" << __LINE__ << "] async_send: magic " << std::showbase << std::hex << magic_num
                                       << " msgcode " << msg_code << " seq " << msg_seq << " length " << length);

    } catch (std::exception& ex) {  // LCOV_EXCL_START
        RpcLogError(RPC_PROXY, ReturnMessage::SERIALIZE_FAILED, "async send caught exception: " << ex.what());
        socket_lock.unlock();
        return vbs::rpc::ReturnMessage::SERIALIZE_FAILED;  // LCOV_EXCL_STOP
    }

    char* buffer = serializeBuffer.getBuffer();
    if (connect_flag) {
        try {
            auto ret = async_send_handle(interface_name, operation_name, func, expire, seq, buffer, length + 32);
            if (ret != vbs::rpc::ReturnMessage::OK) {
                return ret;
            }

        } catch (...) {
            socket_lock.unlock();
            RpcLogError(RPC_PROXY, ReturnMessage::CATCH_EXCEPTION, "catch exception: async send");
            return ReturnMessage::CLIENT_INTERNAL_ERROR;
        }
    } else {
        Client_Stat_Record.req_fail_num++;
        scdr.reset();
        socket_lock.unlock();
        RpcLogError(RPC_PROXY, ReturnMessage::SERVER_NOT_FOUND,
                    "ERROR: async send err because remote server not connected");
        return vbs::rpc::ReturnMessage::SERVER_NOT_FOUND;
    }

    return vbs::rpc::ReturnMessage::OK;
}

int32_t vbs::rpc::transport::UDSProxyTransport::sync_send(const char* const interface_name,
                                                          const char* const operation_name,
                                                          const vbs::rpc::RpcMessageType* request,
                                                          vbs::rpc::RpcMessageType* response, int32_t expire) {
    std::chrono::nanoseconds nsDuration;
    if (expire != -1) {
        nsDuration = std::chrono::nanoseconds(static_cast<int64_t>(expire) * 1000 * 1000);
    } else {
        nsDuration = std::chrono::nanoseconds::max();
    }
    return sync_send(interface_name, operation_name, request, response, nsDuration);
}

int32_t vbs::rpc::transport::UDSProxyTransport::async_send(const char* interface_name, const char* operation_name,
                                                           const vbs::rpc::RpcMessageType* request,
                                                           std::function<void(int32_t, vbs::rpc::RpcMessageType*)> func,
                                                           int32_t expire) {
    std::chrono::nanoseconds nsDuration;
    if (expire != -1) {
        nsDuration = std::chrono::nanoseconds(static_cast<int64_t>(expire) * 1000 * 1000);
    } else {
        nsDuration = std::chrono::nanoseconds::max();
    }
    return async_send(interface_name, operation_name, request, std::move(func), nsDuration);
}

int32_t vbs::rpc::transport::UDSProxyTransport::fire_forget_send(const char* interface_name, const char* operation_name,
                                                                 const vbs::rpc::RpcMessageType* request) {
    uint32_t seq;
    uint32_t length;
    socket_lock.lock();
    {
        try {
            scdr.reset();
            scdr.jump(32);
            RpcLogInfo(RPC_PROXY, "interface is " << interface_name << " operation is " << operation_name);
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

            RpcLogInfo(RPC_PROXY, "[Line:" << __LINE__ << "] handle_recv: magic " << std::showbase << std::hex
                                           << magic_num << " msgcode " << msg_code << " seq " << msg_seq << " length "
                                           << length);

        } catch (std::exception& ex) {  // LCOV_EXCL_START
            RpcLogError(RPC_PROXY, ReturnMessage::SERIALIZE_FAILED, "fire forget caught exception: " << ex.what());
            socket_lock.unlock();
            return vbs::rpc::ReturnMessage::SERIALIZE_FAILED;  // LCOV_EXCL_STOP
        }

        char* buffer = serializeBuffer.getBuffer();

        if (connect_flag) {
            std::unique_lock<std::mutex> lockWait(Sync_OverTime_Stat.mutexWait);

            if (Sync_OverTime_Stat.useflag == WaitFlag::INUSE) {
                RpcLogError(RPC_PROXY, ReturnMessage::OUT_OF_RESOURCES, "sync too many requests\n");
                socket_lock.unlock();
                return vbs::rpc::ReturnMessage::OUT_OF_RESOURCES;
            }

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
                return vbs::rpc::ReturnMessage::SEND_FAILED;  // LCOV_EXCL_STOP
            }
        } else {
            Client_Stat_Record.req_fail_num++;
            scdr.reset();
            socket_lock.unlock();
            RpcLogError(RPC_PROXY, ReturnMessage::SERVER_NOT_FOUND,
                        "ERROR: sync send err because remote server not connected");
            return vbs::rpc::ReturnMessage::SERVER_NOT_FOUND;
        }
    }
    return vbs::rpc::ReturnMessage::OK;
}

int32_t vbs::rpc::transport::UDSProxyTransport::event_register(
    const char* interface_name, const char* operation_name,
    std::function<void(int32_t, vbs::rpc::RpcMessageType*)> func) {
    std::string m_interface_name = interface_name;
    std::string m_operation_name = operation_name;
    std::string event_name = m_interface_name + m_operation_name;
    uint32_t seq;
    uint32_t length;

    socket_lock.lock();
    {
        try {
            scdr.reset();
            scdr.jump(32);
            RpcLogInfo(RPC_PROXY, "interface is " << interface_name << " operation is " << operation_name);
            scdr.serialize(interface_name);
            scdr.serialize(operation_name);

            int32_t magic_tail = RPCTAIL_MAGICNUM;
            scdr << 0;          /* server func ret, not used in request */
            scdr << magic_tail; /* msg tail magic num */

            int32_t magic_num = RPCHEAD_MAGICNUM;
            int32_t msg_code = RPC_MSG_EVENT;
            seq = Client_Stat_Record.req_num;
            Client_Stat_Record.req_num++;
            uint32_t msg_seq = seq;
            length = (uint32_t)scdr.getSerializedDataLength() - 32;

            scdr.reset();
            scdr << magic_num;
            scdr << msg_code;
            scdr << msg_seq;
            scdr << length;

            RpcLogInfo(RPC_PROXY, "[Line:" << __LINE__ << "] handle_recv: magic " << std::showbase << std::hex
                                           << magic_num << " msgcode " << msg_code << " seq " << msg_seq << " length "
                                           << length);
        } catch (std::exception& ex) {  // LCOV_EXCL_START
            RpcLogError(RPC_PROXY, ReturnMessage::SERIALIZE_FAILED, "event register caught exception: " << ex.what());
            socket_lock.unlock();
            return vbs::rpc::ReturnMessage::SERIALIZE_FAILED;  // LCOV_EXCL_STOP
        }

        char* buffer = serializeBuffer.getBuffer();

        if (connect_flag) {
            std::unique_lock<std::mutex> lockWait(Sync_OverTime_Stat.mutexWait);

            if (Sync_OverTime_Stat.useflag == WaitFlag::INUSE) {
                RpcLogError(RPC_PROXY, ReturnMessage::OUT_OF_RESOURCES, "sync too many requests\n");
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
                return vbs::rpc::ReturnMessage::SEND_FAILED;  // LCOV_EXCL_STOP
            }

            std::cv_status cvsts;
            std::chrono::nanoseconds expire(1000000000);
            cvsts = Sync_OverTime_Stat.condWait.wait_for(lockWait, expire);

            if ((cvsts == std::cv_status::timeout) && (Sync_OverTime_Stat.recv_pkt == false)) {
                Sync_OverTime_Stat.useflag = WaitFlag::UNUSED;
                Sync_OverTime_Stat.seqnum = 0;
                if (heartbeat_flag > CLIENT_HEARTBEAT_COUNT) {
                    RpcLogError(RPC_PROXY, ReturnMessage::SERVER_NOT_RESPONDING, "remote server is not responding");
                    return vbs::rpc::ReturnMessage::SERVER_NOT_RESPONDING;
                } else {
                    RpcLogError(RPC_PROXY, ReturnMessage::TIMEOUT, "remote func timeout");
                    return vbs::rpc::ReturnMessage::TIMEOUT;
                }
            } else if (Sync_OverTime_Stat.useflag == WaitFlag::INUSE) {
                int32_t code = msg_head.msg_type;
                int32_t usr_ret = vbs::rpc::ReturnMessage::UNKNOWN;
                size_t responseBufferUse = rpc_message_size;
                char* responsebuf = rpc_message;
                Sync_OverTime_Stat.recv_pkt = false;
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
                                RpcLogError(RPC_PROXY, ReturnMessage::DESERIALIZE_FAILED,
                                            "sync send get interface&operation name caught exception: "
                                                << ex.what());  // LCOV_EXCL_STOP
                            }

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
                                        RpcLogError(RPC_PROXY, ReturnMessage::MESSAGE_ERROR,
                                                    "remote msg tail err tail is: "
                                                        << std::to_string(msg_tail) << " local msg tail is"
                                                        << std::to_string(RPCTAIL_MAGICNUM));  // LCOV_EXCL_LINE
                                    }
                                } catch (...) {  // LCOV_EXCL_START
                                    RpcLogInfo(RPC_PROXY,
                                               "remote rpc server dose not support msg tail");  // LCOV_EXCL_STOP
                                }
                                Client_Stat_Record.rep_success_num++;
                            } else {
                                Client_Stat_Record.rep_fail_num++;  // LCOV_EXCL_START
                                RpcLogError(RPC_PROXY, ReturnMessage::MESSAGE_ERROR,
                                            "ERROR: Bad reply, reply to other operation");
                                usr_ret = vbs::rpc::ReturnMessage::MESSAGE_ERROR;  // LCOV_EXCL_STOP
                            }
                        } else if (code == RPC_MSG_FAIL) {
                            Client_Stat_Record.rep_fail_num++;
                            int32_t err_return;
                            std::string errormsg;
                            try {
                                dcdr.deserialize(err_return);
                                dcdr.deserialize(errormsg);
                                RpcLogInfo(RPC_PROXY, "server return : " << err_return << " err: " << errormsg.data());
                            } catch (const std::exception& ex) {  // LCOV_EXCL_START
                                RpcLogError(RPC_PROXY, ReturnMessage::DESERIALIZE_FAILED,
                                            "sync send code -1 caught exception: " << ex.what());
                                err_return = vbs::rpc::ReturnMessage::DESERIALIZE_FAILED;  // LCOV_EXCL_STOP
                            }
                            usr_ret = err_return;
                        } else {
                            Client_Stat_Record.rep_fail_num++;  // LCOV_EXCL_START
                            RpcLogError(RPC_PROXY, ReturnMessage::MESSAGE_ERROR,
                                        "ERROR: CDR message is not a reply or error message");
                            usr_ret = vbs::rpc::ReturnMessage::MESSAGE_ERROR;  // LCOV_EXCL_STOP
                        }
                    }
                } else {
                    RpcLogError(
                        RPC_PROXY, ReturnMessage::CLIENT_INTERNAL_ERROR,
                        "ERROR: sync receive err because msg size not equal msghead bodylength "  // LCOV_EXCL_START
                            << "msg_size is: " << rpc_message_size << "msg_head body length is: " << msg_head.body_len);
                    usr_ret = vbs::rpc::ReturnMessage::CLIENT_INTERNAL_ERROR;  // LCOV_EXCL_STOP
                }
                Sync_OverTime_Stat.useflag = WaitFlag::UNUSED;
                Sync_OverTime_Stat.seqnum = 0;

                registerCallback(event_name, std::move(func));

                return usr_ret;
            }
        } else {
            Client_Stat_Record.req_fail_num++;
            scdr.reset();
            socket_lock.unlock();
            RpcLogError(RPC_PROXY, ReturnMessage::SERVER_NOT_FOUND,
                        "ERROR: sync send err because remote server not connected");
            return vbs::rpc::ReturnMessage::SERVER_NOT_FOUND;
        }
    }

    return vbs::rpc::ReturnMessage::OK;
}

void vbs::rpc::transport::UDSProxyTransport::heartbeat() {
    std::chrono::seconds expire(CLIENT_HEARTBEAT_TIMEOUT);

    while (1) {
        std::unique_lock<std::mutex> lockWait(Heartbeat_OverTime_Stat.mutexWait);
        if (delete_flag == true) {
            break;
        }
        std::cv_status cvsts = Heartbeat_OverTime_Stat.condWait.wait_for(lockWait, expire);

        if (cvsts == std::cv_status::timeout) {
            if (heartbeat_flag > CLIENT_HEARTBEAT_COUNT) {
                RpcLogError(RPC_PROXY, ReturnMessage::SERVER_NOT_RESPONDING,
                            "heartbeat failed: " << heartbeat_flag << " times no heartbeat response");
            }
            heartbeat_flag++;
            RpcLogInfo(RPC_PROXY, "send heartbeat and heartbeat_flag is: " << heartbeat_flag);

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
                    RpcLogError(RPC_PROXY, ReturnMessage::SERIALIZE_FAILED,
                                "heartbeat caught exception: " << ex.what());
                    socket_lock.unlock();
                    continue;  // LCOV_EXCL_STOP
                }

                char* buffer = serializeBuffer.getBuffer();

                if (connect_flag) {
                    if (Heartbeat_OverTime_Stat.useflag == WaitFlag::INUSE) {
                        RpcLogError(RPC_PROXY, ReturnMessage::OUT_OF_RESOURCES,
                                    "heartbeat sync send too many requests\n");  // LCOV_EXCL_START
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
                        RpcLogError(RPC_PROXY, ReturnMessage::SEND_FAILED, "heartbeat send fail\n");  // LCOV_EXCL_STOP
                    }
                } else {
                    Client_Stat_Record.req_fail_num++;
                    scdr.reset();
                    socket_lock.unlock();
                    RpcLogError(RPC_PROXY, ReturnMessage::SERVER_NOT_FOUND, "heartbeat server not found\n");
                }
            }
        } else {
            if (delete_flag == true) {
                return;
            }
        }
    }
}

/* call this func must in socket lock */
void vbs::rpc::transport::UDSProxyTransport::clean_async() {
    for (int32_t i = 0; i < 10; i++) {
        if (OverTime_Stat[i].useflag == WaitFlag::INUSE) {
            std::unique_lock<std::mutex> lockWait(OverTime_Stat[i].mutexWait);
            OverTime_Stat[i].condWait.notify_one();
            lockWait.unlock();
        }
    }
}

/* call this func must in socket lock */
void vbs::rpc::transport::UDSProxyTransport::clean_sync() {
    std::unique_lock<std::mutex> lockWait(Sync_OverTime_Stat.mutexWait);
    if (Sync_OverTime_Stat.useflag == WaitFlag::INUSE) {
        Sync_OverTime_Stat.useflag = WaitFlag::UNUSED;
        Sync_OverTime_Stat.condWait.notify_one();
    }
    lockWait.unlock();
}

void vbs::rpc::transport::UDSProxyTransport::client_offline(const char* interface_name) {
    std::string m_interface_name = interface_name;
    uint32_t length;

    socket_lock.lock();
    {
        try {
            scdr.reset();
            scdr.jump(32);
            RpcLogInfo(RPC_PROXY, "client offline interface is " << interface_name);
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

            RpcLogInfo(RPC_PROXY, "[Line:" << __LINE__ << "] handle_recv: magic " << std::showbase << std::hex
                                           << magic_num << " msgcode " << msg_code << " seq " << msg_seq << " length "
                                           << length);
        } catch (std::exception& ex) {  // LCOV_EXCL_START
            RpcLogError(RPC_PROXY, ReturnMessage::SERIALIZE_FAILED, "event register caught exception: " << ex.what());
            socket_lock.unlock();
            return;  // LCOV_EXCL_STOP
        }

        char* buffer = serializeBuffer.getBuffer();

        if (connect_flag) {
            std::unique_lock<std::mutex> lockWait(Sync_OverTime_Stat.mutexWait);

            if (Sync_OverTime_Stat.useflag == WaitFlag::INUSE) {
                RpcLogError(RPC_PROXY, ReturnMessage::OUT_OF_RESOURCES, "sync too many requests\n");  // LCOV_EXCL_START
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
