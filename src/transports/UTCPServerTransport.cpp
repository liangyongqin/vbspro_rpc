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
#include <utils/RpcLog.h>
#include <utils/Messages.h>
#include "UTCPServerTransport.h"
#include "../server/RpcServerTransportManager.h"

#include <transport/TransportFactory.hpp>
#include <transport/TCPv4TransportDescriptor.h>
#include <transport/MessageReceiverInterface.h>

namespace vbs {
namespace rpc {
namespace transport {

class UTCPSession : public Session {
 public:
    UTCPSession(const Locator_t& loc, UTCPServerTransport* utcp_transport)
        : loc_(loc), utcp_transport_(utcp_transport) {}

    virtual ~UTCPSession() {}

    virtual int32_t sync_send(void* data, size_t dataLength) {
        return utcp_transport_->sync_send(data, dataLength, this);
    }

    virtual int32_t sync_recv(char* buffer, size_t bufferLength, size_t& dataToRead) {
        return utcp_transport_->sync_recv(buffer, bufferLength, dataToRead, this);
    }

    virtual int32_t async_send(void* data, size_t dataLength) {
        return utcp_transport_->async_send(data, dataLength, this);
    }

    bool open() {
        bool ret = false;
        Locator_t local_loc;

        ret = utcp_transport_->m_transportFactory->BuildSendResources(utcp_transport_->m_name, loc_, local_loc);
        if (ret == false) {
            RpcLogError(RPC_SERVER, ReturnMessage::TRANSPORT_ERROR, "BuildSendResources fail");
        }

        return ret;
    }

    void close() {
        if (utcp_transport_->m_transportFactory->CleanSendResource(utcp_transport_->m_name, loc_) == false) {
            RpcLogError(RPC_SERVER, ReturnMessage::TRANSPORT_ERROR, "CleanSendResource fail");
        }
    }

    Locator_t& locator() { return loc_; }

 private:
    Locator_t loc_;
    UTCPServerTransport* utcp_transport_;
};

class UTCPMessageReceiver : public vbs::transport::MessageReceiverInterface {
 public:
    UTCPMessageReceiver(UTCPServerTransport* utcp_transport) : m_transport(utcp_transport) {}

    virtual ~UTCPMessageReceiver() {}

    virtual void processAccepted(const Locator_t& local_locator, const Locator_t& remote_locator) override {
        UTCPSession* utcp_session = nullptr;
        Locator_t loc;
        (void)local_locator;

        RpcLogInfo(RPC_SERVER, "processAccepted " << IPLocator::toIPv4string(remote_locator));

        utcp_session = new UTCPSession(remote_locator, m_transport);

        if (utcp_session->open() == false) {
            delete utcp_session;
            return;
        }

        m_transport->m_mutex.lock();
        m_transport->m_session_set.insert(utcp_session);
        m_transport->m_mutex.unlock();

        std::string ip_address = IPLocator::toIPv4string(remote_locator) + ":" + std::to_string(remote_locator.port);

        m_transport->m_manager->on_connection_created(ip_address, utcp_session);
    }

    virtual void processMsg(const unsigned char* data, const uint32_t size, const Locator_t& local_locator,
                            const Locator_t& remote_locator) override {
        (void)local_locator;

        RpcLogInfo(RPC_SERVER, "processMsg");

        std::string ip_address = IPLocator::toIPv4string(remote_locator) + ":" + std::to_string(remote_locator.port);

        m_transport->m_manager->on_message_received(ip_address, data, size);
    }

    virtual void processDisconnected(const Locator_t& local_locator, const Locator_t& remote_locator) override {
        Session* session = nullptr;
        UTCPSession* utcp_session = nullptr;
        (void)local_locator;

        RpcLogInfo(RPC_SERVER, "processDisconnected");

        std::string ip_address = IPLocator::toIPv4string(remote_locator) + ":" + std::to_string(remote_locator.port);

        m_transport->m_manager->on_connection_destroyed(ip_address, session);

        utcp_session = dynamic_cast<UTCPSession*>(session);
        if (utcp_session == nullptr) {
            return;
        }

        m_transport->m_mutex.lock();
        m_transport->m_session_set.erase(utcp_session);
        utcp_session->close();
        delete utcp_session;
        m_transport->m_mutex.unlock();
    }

 public:
    UTCPServerTransport* m_transport;
};

UTCPServerTransport::UTCPServerTransport(server::RpcServerTransportManager* manager, const std::string& ip_address)
    : ServerTransport(manager),
      m_name(manager->get_service_name() + "Server"),
      m_ip_address(ip_address),
      m_descriptor(nullptr) {
    m_descriptor = new vbs::transport::TCPv4TransportDescriptor();
    m_message_receiver = new UTCPMessageReceiver(this);
}

UTCPServerTransport::~UTCPServerTransport() {
    if (m_descriptor != nullptr) {
        delete m_descriptor;
    }
    if (m_message_receiver != nullptr) {
        delete m_message_receiver;
    }
}

int32_t UTCPServerTransport::run() {
    bool ret = false;
    uint32_t size = 0;
    uint16_t port = 0;
    size_t index = 0;
    std::string ip;
    Locator_t tcpServerLocator;
    vbs::transport::RTCPHeader rtcp_header_(RPCHEAD_MAGICNUM, 32, 12);

    index = m_ip_address.find(':', 1);
    ip = m_ip_address.substr(0, index);
    port = static_cast<uint16_t>(atoi(m_ip_address.substr(index + 1).c_str()));

    m_transportFactory = vbs::transport::TransportFactory::get_instance();
    if (m_transportFactory == nullptr) {
        RpcLogError(RPC_SERVER, ReturnMessage::TRANSPORT_ERROR, "get transportFactory fail");
        return ReturnMessage::TRANSPORT_ERROR;
    }

    tcpServerLocator.port = port;
    tcpServerLocator.kind = LOCATOR_KIND_TCPv4;
    IPLocator::setIPv4(tcpServerLocator, ip);

    m_descriptor->add_listener_port(port);
    m_descriptor->set_rtcp_header(rtcp_header_);

    ret = m_transportFactory->RegisterTransport(m_name, m_descriptor);
    if (ret == false) {
        RpcLogError(RPC_SERVER, ReturnMessage::TRANSPORT_ERROR, "Register transport fail");
        return ReturnMessage::TRANSPORT_ERROR;
    }

    size = std::numeric_limits<uint32_t>::max();
    bool already_open;
    m_receiver_resource =
        m_transportFactory->BuildReceiverResources(m_name, tcpServerLocator, size, already_open, m_message_receiver);
    if (m_receiver_resource == nullptr) {
        RpcLogError(RPC_SERVER, ReturnMessage::TRANSPORT_ERROR, "build receiver resources fail");
        return ReturnMessage::TRANSPORT_ERROR;
    }

    return ReturnMessage::OK;
}

void UTCPServerTransport::stop() {
    if (m_receiver_resource != nullptr) {
        m_receiver_resource->disable();
        m_receiver_resource->UnregisterReceiver(m_message_receiver);
    }

    {
        std::lock_guard<std::mutex> lock(m_mutex);
        for (const auto& utcp_session : m_session_set) {
            utcp_session->close();
            delete utcp_session;
        }
    }

    if (m_transportFactory->UnregisterTransport(m_name, m_descriptor->get_type()) == false) {
        RpcLogError(RPC_SERVER, ReturnMessage::TRANSPORT_ERROR, "UnRegister transport faild");
    }
}

int32_t UTCPServerTransport::sync_send(void* data, size_t dataLength, Session* session) {
    bool ret = 0;
    UTCPSession* utcp_session = nullptr;

    if (data == nullptr || session == nullptr) {
        return ReturnMessage::BAD_PARAMETER;
    }

    utcp_session = dynamic_cast<UTCPSession*>(session);
    if (utcp_session == nullptr) {
        return ReturnMessage::BAD_PARAMETER;
    }

    m_mutex.lock();

    if (m_session_set.count(utcp_session) == 0) {  //in case connection close while send is calling
        m_mutex.unlock();
        return ReturnMessage::SEND_FAILED;
    }

    utcp_session->lock();
    ret = m_transportFactory->Send(m_name, (unsigned char*)data, dataLength, utcp_session->locator());
    if (ret == false) {
        utcp_session->unlock();
        m_mutex.unlock();
        RpcLogError(RPC_SERVER, ReturnMessage::TRANSPORT_ERROR, "send fail, error code = " << ret);
        return ReturnMessage::SEND_FAILED;
    }
    utcp_session->unlock();

    m_mutex.unlock();

    RpcLogInfo(RPC_SERVER, "server send response : " << dataLength);

    return ReturnMessage::OK;
}

int32_t UTCPServerTransport::sync_recv(char* buffer, size_t bufferLength, size_t& dataToRead, Session* session) {
    (void)buffer;
    (void)bufferLength;
    (void)dataToRead;
    (void)session;

    return ReturnMessage::UNIMPLEMENTED;
}

int32_t UTCPServerTransport::async_send(void* data, size_t dataLength, Session* session) {
    return sync_send(data, dataLength, session);
}

std::string& UTCPServerTransport::ip_address() {
    return m_ip_address;
}

}  // namespace transport
}  // namespace rpc
}  // namespace vbs
