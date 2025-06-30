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
#include <transport/TransportFactory.hpp>
#include <transport/UDSDgramTransportDescriptor.h>
#include <transport/MessageReceiverInterface.h>
#include "UDSDiscoveryTransport.h"

namespace vbs {
namespace rpc {
namespace transport {

class UDSDgramMessageReceiver : public vbs::transport::MessageReceiverInterface {
 public:
    UDSDgramMessageReceiver(UDSDiscoveryTransport* local_transport) : m_transport(local_transport) {}

    virtual ~UDSDgramMessageReceiver() {}

    virtual void processMsg(const unsigned char* data, const uint32_t size, const Locator_t& local_locator,
                            const Locator_t& remote_locator) override {
        (void)local_locator;

        char* char_data = const_cast<char*>(reinterpret_cast<const char*>(data));

        AddressInfo address_info;
        address_info.type = TransportType::UDS;
        address_info.address = std::string(reinterpret_cast<const char*>(remote_locator.address));

        m_transport->m_cb(char_data, size, std::move(address_info));
    }

 public:
    UDSDiscoveryTransport* m_transport;
};

UDSDiscoveryTransport::UDSDiscoveryTransport(std::string name) : DiscoveryTransport(std::move(name)) {
    m_transport_type = TransportType::UDS;
    m_descriptor = new vbs::transport::UDSDgramTransportDescriptor();
    m_message_receiver = new UDSDgramMessageReceiver(this);
}

UDSDiscoveryTransport::~UDSDiscoveryTransport() {
    if (m_descriptor != nullptr) {
        delete m_descriptor;
    }
    if (m_message_receiver != nullptr) {
        delete m_message_receiver;
    }
}

int32_t UDSDiscoveryTransport::run(recv_callback cb) {
    bool ret = false;
    uint32_t size = 0;
    Locator_t locator;

    m_cb = std::move(cb);

    locator.kind = LOCATOR_KIND_UDS;
    std::memset(locator.address, 0, LOCATOR_ADDRESS_MAX_LEN);
    std::snprintf(reinterpret_cast<char*>(locator.address), LOCATOR_ADDRESS_MAX_LEN, "%s", m_name.c_str());

    m_transportFactory = vbs::transport::TransportFactory::get_instance();
    if (m_transportFactory == nullptr) {
        RpcLogError(RPC_DISCOVERY, ReturnMessage::TRANSPORT_ERROR, "get transportFactory fail");
        return ReturnMessage::TRANSPORT_ERROR;
    }

    ret = m_transportFactory->RegisterTransport(m_name, m_descriptor);
    if (ret == false) {
        RpcLogError(RPC_DISCOVERY, ReturnMessage::TRANSPORT_ERROR, "Register transport fail");
        return ReturnMessage::TRANSPORT_ERROR;
    }

    ret = m_transportFactory->BuildSendResources(m_name, locator);
    if (ret == false) {
        m_transportFactory->UnregisterTransport(m_name, m_descriptor->get_type());
        RpcLogError(RPC_DISCOVERY, ReturnMessage::TRANSPORT_ERROR, "build send resources fail");
        return ReturnMessage::TRANSPORT_ERROR;
    }

    size = std::numeric_limits<uint32_t>::max();
    bool already_open;
    m_receiver_resource =
        m_transportFactory->BuildReceiverResources(m_name, locator, size, already_open, m_message_receiver);
    if (m_receiver_resource == nullptr) {
        m_transportFactory->UnregisterTransport(m_name, m_descriptor->get_type());
        RpcLogError(RPC_DISCOVERY, ReturnMessage::TRANSPORT_ERROR, "build receiver resources fail");
        return ReturnMessage::TRANSPORT_ERROR;
    }

    return ReturnMessage::OK;
}

void UDSDiscoveryTransport::stop() {
    if (m_receiver_resource != nullptr) {
        m_receiver_resource->disable();
        m_receiver_resource->UnregisterReceiver(m_message_receiver);
    }

    if (m_transportFactory->UnregisterTransport(m_name, m_descriptor->get_type()) == false) {
        RpcLogError(RPC_DISCOVERY, ReturnMessage::TRANSPORT_ERROR, "UnRegister transport fail");
    }
}

int32_t UDSDiscoveryTransport::send(void* data, size_t dataLength, const std::string& remote_address) {
    bool ret = false;
    Locator_t remote_locator;

    remote_locator.kind = LOCATOR_KIND_UDS;
    std::memset(remote_locator.address, 0, LOCATOR_ADDRESS_MAX_LEN);
    std::snprintf(reinterpret_cast<char*>(remote_locator.address), LOCATOR_ADDRESS_MAX_LEN, "%s",
                  remote_address.c_str());

    ret = m_transportFactory->Send(m_name, (unsigned char*)data, dataLength, remote_locator);
    if (ret == false) {
        RpcLogError(RPC_DISCOVERY, ReturnMessage::TRANSPORT_ERROR, "send fail");
        return ReturnMessage::SEND_FAILED;
    }

    return ReturnMessage::OK;
}

bool UDSDiscoveryTransport::is_available() {
    return true;
}

}  // namespace transport
}  // namespace rpc
}  // namespace vbs
