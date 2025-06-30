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
#include "UDSServerTransport.h"
#include "../server/RpcServerTransportManager.h"

#include <transport/TransportFactory.hpp>
#include <transport/UDSStreamTransportDescriptor.h>
#include <transport/MessageReceiverInterface.h>

namespace vbs {
namespace rpc {
namespace transport {

class UDSSession : public Session {
 public:
    UDSSession(const Locator_t& loc, UDSServerTransport* uds_transport) : loc_(loc), uds_transport_(uds_transport) {}

    virtual ~UDSSession() {}

    virtual int32_t sync_send(void* data, size_t dataLength) {
        return uds_transport_->sync_send(data, dataLength, this);
    }

    virtual int32_t sync_recv(char* buffer, size_t bufferLength, size_t& dataToRead) {
        return uds_transport_->sync_recv(buffer, bufferLength, dataToRead, this);
    }

    virtual int32_t async_send(void* data, size_t dataLength) {
        return uds_transport_->async_send(data, dataLength, this);
    }

    bool open() {
        bool ret = false;
        Locator_t local_loc;

        ret = uds_transport_->m_transportFactory->BuildSendResources(uds_transport_->m_name, loc_, local_loc);
        if (ret == false) {
            RpcLogError(RPC_SERVER, ReturnMessage::TRANSPORT_ERROR, "BuildSendResources fail");
        }

        return ret;
    }

    void close() {
        if (uds_transport_->m_transportFactory->CleanSendResource(uds_transport_->m_name, loc_) == false) {
            RpcLogError(RPC_SERVER, ReturnMessage::TRANSPORT_ERROR, "CleanSendResource fail");
        }
    }

    Locator_t& locator() { return loc_; }

 private:
    Locator_t loc_;
    UDSServerTransport* uds_transport_;
};

class UDSMessageReceiver : public vbs::transport::MessageReceiverInterface {
 public:
    UDSMessageReceiver(UDSServerTransport* uds_transport) : m_transport(uds_transport) {}

    virtual ~UDSMessageReceiver() {}

    virtual void processAccepted(const Locator_t& local_locator, const Locator_t& remote_locator) override {
        UDSSession* uds_session = nullptr;
        Locator_t loc;
        (void)local_locator;

        RpcLogInfo(RPC_SERVER,
                   "processAccepted " << std::string(reinterpret_cast<const char*>(remote_locator.address)));

        uds_session = new UDSSession(remote_locator, m_transport);

        if (uds_session->open() == false) {
            delete uds_session;
            return;
        }

        m_transport->m_mutex.lock();
        m_transport->m_session_set.insert(uds_session);
        m_transport->m_mutex.unlock();

        std::string path = IPLocator::getPathFromLocator(remote_locator);

        m_transport->m_manager->on_connection_created(path, uds_session);
    }

    virtual void processMsg(const unsigned char* data, const uint32_t size, const Locator_t& local_locator,
                            const Locator_t& remote_locator) override {
        (void)local_locator;

        RpcLogInfo(RPC_SERVER, "processMsg");

        std::string path = IPLocator::getPathFromLocator(remote_locator);

        m_transport->m_manager->on_message_received(path, data, size);
    }

    virtual void processDisconnected(const Locator_t& local_locator, const Locator_t& remote_locator) override {
        Session* session = nullptr;
        UDSSession* uds_session = nullptr;
        (void)local_locator;

        RpcLogInfo(RPC_SERVER, "processDisconnected");

        std::string path = IPLocator::getPathFromLocator(remote_locator);

        m_transport->m_manager->on_connection_destroyed(path, session);

        uds_session = dynamic_cast<UDSSession*>(session);
        if (uds_session == nullptr) {
            return;
        }

        m_transport->m_mutex.lock();
        m_transport->m_session_set.erase(uds_session);
        uds_session->close();
        delete uds_session;
        m_transport->m_mutex.unlock();
    }

 public:
    UDSServerTransport* m_transport;
};

UDSServerTransport::UDSServerTransport(server::RpcServerTransportManager* manager, const std::string& path)
    : ServerTransport(manager), m_name(manager->get_service_name() + "Server"), m_path(path), m_descriptor(nullptr) {
    m_descriptor = new vbs::transport::UDSStreamTransportDescriptor();
    m_message_receiver = new UDSMessageReceiver(this);
}

UDSServerTransport::~UDSServerTransport() {
    if (m_descriptor != nullptr) {
        delete m_descriptor;
    }
    if (m_message_receiver != nullptr) {
        delete m_message_receiver;
    }
}

int32_t UDSServerTransport::run() {
    bool ret = false;
    uint32_t size = 0;
    Locator_t udsServerLocator;
    vbs::transport::RTCPHeader rtcp_header_(RPCHEAD_MAGICNUM, 32, 12);

    m_transportFactory = vbs::transport::TransportFactory::get_instance();
    if (m_transportFactory == nullptr) {
        RpcLogError(RPC_SERVER, ReturnMessage::TRANSPORT_ERROR, "get transportFactory fail");
        return ReturnMessage::TRANSPORT_ERROR;
    }

    udsServerLocator.kind = LOCATOR_KIND_UDS_STREAM;
    IPLocator::setPathToLocator(m_path, udsServerLocator);

    m_descriptor->add_listener_path(m_path);
    m_descriptor->set_rtcp_header(rtcp_header_);

    ret = m_transportFactory->RegisterTransport(m_name, m_descriptor);
    if (ret == false) {
        RpcLogError(RPC_SERVER, ReturnMessage::TRANSPORT_ERROR, "Register transport fail");
        return ReturnMessage::TRANSPORT_ERROR;
    }

    size = std::numeric_limits<uint32_t>::max();
    bool already_open;
    m_receiver_resource =
        m_transportFactory->BuildReceiverResources(m_name, udsServerLocator, size, already_open, m_message_receiver);
    if (m_receiver_resource == nullptr) {
        RpcLogError(RPC_SERVER, ReturnMessage::TRANSPORT_ERROR, "build receiver resources fail");
        return ReturnMessage::TRANSPORT_ERROR;
    }

    return ReturnMessage::OK;
}

void UDSServerTransport::stop() {
    if (m_receiver_resource != nullptr) {
        m_receiver_resource->disable();
        m_receiver_resource->UnregisterReceiver(m_message_receiver);
    }

    {
        std::lock_guard<std::mutex> lock(m_mutex);
        for (const auto& uds_session : m_session_set) {
            uds_session->close();
            delete uds_session;
        }
    }

    if (m_transportFactory->UnregisterTransport(m_name, m_descriptor->get_type()) == false) {
        RpcLogError(RPC_SERVER, ReturnMessage::TRANSPORT_ERROR, "UnRegister transport faild");
    }
}

int32_t UDSServerTransport::sync_send(void* data, size_t dataLength, Session* session) {
    bool ret = 0;
    UDSSession* uds_session = nullptr;

    if (data == nullptr || session == nullptr) {
        return ReturnMessage::BAD_PARAMETER;
    }

    uds_session = dynamic_cast<UDSSession*>(session);
    if (uds_session == nullptr) {
        return ReturnMessage::BAD_PARAMETER;
    }

    m_mutex.lock();

    if (m_session_set.count(uds_session) == 0) {  //in case connection close while send is calling
        m_mutex.unlock();
        return ReturnMessage::SEND_FAILED;
    }

    uds_session->lock();
    ret = m_transportFactory->Send(m_name, (unsigned char*)data, dataLength, uds_session->locator());
    if (ret == false) {
        uds_session->unlock();
        m_mutex.unlock();
        RpcLogError(RPC_SERVER, ReturnMessage::TRANSPORT_ERROR, "send fail, error code = " << ret);
        return ReturnMessage::SEND_FAILED;
    }
    uds_session->unlock();

    m_mutex.unlock();

    RpcLogInfo(RPC_SERVER, "server send response : " << dataLength);

    return ReturnMessage::OK;
}

int32_t UDSServerTransport::sync_recv(char* buffer, size_t bufferLength, size_t& dataToRead, Session* session) {
    (void)buffer;
    (void)bufferLength;
    (void)dataToRead;
    (void)session;

    return ReturnMessage::UNIMPLEMENTED;
}

int32_t UDSServerTransport::async_send(void* data, size_t dataLength, Session* session) {
    return sync_send(data, dataLength, session);
}

std::string& UDSServerTransport::path() {
    return m_path;
}

}  // namespace transport
}  // namespace rpc
}  // namespace vbs
