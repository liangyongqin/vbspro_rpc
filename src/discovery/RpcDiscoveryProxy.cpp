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

#include <utils/Messages.h>
#include <utils/RpcDataType.hpp>
#include <utils/RpcLog.h>
#include <utils/RpcReturnCode.hpp>
#include <utils/Utilities.h>
#include "RpcDiscoveryProxy.h"
#if !defined(_WIN32)
#include "../transports/UDSDiscoveryTransport.h"
#endif
#include "../transports/RTPSDiscoveryTransport.h"

namespace vbs {
namespace rpc {

RpcDiscoveryProxy discovery_proxy;

RpcDiscoveryProxy::RpcDiscoveryProxy()
    : m_use_count(0), m_local_address(""), m_remote_address(""), m_transport(nullptr) {}

RpcDiscoveryProxy::~RpcDiscoveryProxy() {}

int32_t RpcDiscoveryProxy::set_UDSTransport() {
#if !defined(_WIN32)
    int32_t ret = 0;

    try {
        m_transport = new transport::UDSDiscoveryTransport(m_local_address);
    } catch (...) {  // LCOV_EXCL_START
        RpcLogError(RPC_DISCOVERY, ReturnMessage::INITIALIZE_ERROR, "create UDS transport fail: " << m_local_address);
        return ReturnMessage::INITIALIZE_ERROR;
    }  // LCOV_EXCL_STOP

    ret = m_transport->run(std::bind(&RpcDiscoveryProxy::discovery_entry, this, std::placeholders::_1,
                                     std::placeholders::_2, std::placeholders::_3));
    if (ret != ReturnMessage::OK) {  // LCOV_EXCL_START
        delete m_transport;
        m_transport = nullptr;
        RpcLogError(RPC_DISCOVERY, ret, "run UDS transport fail: " << m_local_address);
        return ret;
    }  // LCOV_EXCL_STOP

    RpcLogInfo(RPC_DISCOVERY, "set UDS transport success: " << m_local_address);

    return ReturnMessage::OK;
#else
    RpcLogError(RPC_DISCOVERY, ReturnMessage::TRANSPORT_ERROR, "UDS transport is not supported on Windows");
    return ReturnMessage::TRANSPORT_ERROR;
#endif
}

int32_t RpcDiscoveryProxy::set_RTPSTransport() {
    int32_t ret = 0;

    std::string topic_name(RPC_DISCOVERY_TOPIC_NAME_PREFIX + std::to_string(get_host_id()));

    try {
        m_transport = new transport::RTPSDiscoveryTransport(topic_name, transport::RTPSTransportRole::REQUESTER);
    } catch (...) {  // LCOV_EXCL_START
        RpcLogError(RPC_DISCOVERY, ReturnMessage::INITIALIZE_ERROR, "create RTPS transport fail: " << topic_name);
        return ReturnMessage::INITIALIZE_ERROR;
    }  // LCOV_EXCL_STOP

    ret = m_transport->run(std::bind(&RpcDiscoveryProxy::discovery_entry, this, std::placeholders::_1,
                                     std::placeholders::_2, std::placeholders::_3));
    if (ret != ReturnMessage::OK) {  // LCOV_EXCL_START
        delete m_transport;
        m_transport = nullptr;
        RpcLogError(RPC_DISCOVERY, ret, "run RTPS transport fail: " << topic_name);
        return ret;
    }  // LCOV_EXCL_STOP

    RpcLogInfo(RPC_DISCOVERY, "set RTPS transport success: " << topic_name);

    return ReturnMessage::OK;
}

void RpcDiscoveryProxy::remove_AllTransport() {
    if (m_transport != nullptr) {
        m_transport->stop();
        delete m_transport;
        m_transport = nullptr;
    }
}

int32_t RpcDiscoveryProxy::run(TransportType type, const std::string& remote_address) {
    int32_t ret = 0;

    std::unique_lock<std::mutex> lock(m_mutex);

    if (m_remote_address != "") {
        if (remote_address != "" && remote_address + "R" != m_remote_address) {  // LCOV_EXCL_START
            RpcLogError(RPC_DISCOVERY, ReturnMessage::INITIALIZE_ERROR,
                        "discovery proxy already has an remote_address: " << m_remote_address << " " << remote_address);
            return ReturnMessage::INITIALIZE_ERROR;
        }  // LCOV_EXCL_STOP
    }

    if (m_use_count > 0) {
        m_use_count++;
        return ReturnMessage::OK;
    }

    m_local_address = "RpcD" + vbs::rpc::to_hex_string(vbs::rpc::get_process_id() & 0xFFFFFF);

    if (remote_address == "") {
        m_remote_address = RPC_MANAGER_PATH;
    } else {
        m_remote_address = remote_address + "R";
    }

    if (type == TransportType::UDS) {
#if !defined(_WIN32)
        ret = this->set_UDSTransport();
        if (ret != ReturnMessage::OK) {  // LCOV_EXCL_START
            this->remove_AllTransport();
            RpcLogError(RPC_DISCOVERY, ret, "set UDS transport fail");
            return ret;
        }  // LCOV_EXCL_STOP
#else
        RpcLogError(RPC_DISCOVERY, ReturnMessage::TRANSPORT_ERROR, "UDS transport is not supported on Windows");
        return ReturnMessage::TRANSPORT_ERROR;
#endif
    } else if (type == TransportType::RTPS) {
        ret = this->set_RTPSTransport();
        if (ret != ReturnMessage::OK) {  // LCOV_EXCL_START
            this->remove_AllTransport();
            RpcLogError(RPC_DISCOVERY, ret, "set RTPS transport fail");
            return ret;
        }  // LCOV_EXCL_STOP
    }

    m_use_count++;

    return ReturnMessage::OK;
}

void RpcDiscoveryProxy::stop() {

    std::unique_lock<std::mutex> lock(m_mutex);

    if (m_use_count <= 0) {
        return;
    }

    m_use_count--;

    if (m_use_count != 0) {
        return;
    }

    this->remove_AllTransport();
}

//TODO: notify server if this operation failed? May be just print log is enough
int32_t RpcDiscoveryProxy::register_service(RpcOfferMessage* offer_info) {
    int32_t ret = 0;

    if (offer_info == nullptr) {
        return ReturnMessage::BAD_PARAMETER;
    }

    vbsutil::ecdr::FastBuffer cdrBuffer;
    vbsutil::ecdr::Cdr scdr(cdrBuffer);

    scdr.jump(MSG_HEADER_SIZE);

    try {
        offer_info->serialize(scdr);
    } catch (const std::exception& ex) {  // LCOV_EXCL_START
        RpcLogError(RPC_DISCOVERY, ReturnMessage::SERIALIZE_FAILED, "serialize offer message fail" << ex.what());
        return ReturnMessage::SERIALIZE_FAILED;
    }  // LCOV_EXCL_STOP

    ret = this->send_message(scdr, RpcDiscoveryType::REGISTER);
    if (ret != ReturnMessage::OK) {
        return ret;
    }

    return ReturnMessage::OK;
}

int32_t RpcDiscoveryProxy::unregister_service(RpcStopOfferMessage* stop_offer_info) {
    int32_t ret = 0;

    if (stop_offer_info == nullptr) {
        return ReturnMessage::BAD_PARAMETER;
    }

    vbsutil::ecdr::FastBuffer cdrBuffer;
    vbsutil::ecdr::Cdr scdr(cdrBuffer);

    scdr.jump(MSG_HEADER_SIZE);

    try {
        stop_offer_info->serialize(scdr);
    } catch (const std::exception& ex) {  // LCOV_EXCL_START
        RpcLogError(RPC_DISCOVERY, ReturnMessage::SERIALIZE_FAILED, "serialize offer message fail" << ex.what());
        return ReturnMessage::SERIALIZE_FAILED;
    }  // LCOV_EXCL_STOP

    ret = this->send_message(scdr, RpcDiscoveryType::UNREGISTER);
    if (ret != ReturnMessage::OK) {
        return ret;
    }

    return ReturnMessage::OK;
}

int32_t RpcDiscoveryProxy::find_service(RpcFindMessage* find_info, discovery_callback func) {
    int32_t ret = 0;

    if (find_info == nullptr || func == nullptr) {
        return ReturnMessage::BAD_PARAMETER;
    }

    m_cb_table_mutex.lock();
    m_cb_table[find_info->interface_name] = std::move(func);
    m_cb_table_mutex.unlock();

    vbsutil::ecdr::FastBuffer cdrBuffer;
    vbsutil::ecdr::Cdr scdr(cdrBuffer);

    scdr.jump(MSG_HEADER_SIZE);

    try {
        find_info->serialize(scdr);
    } catch (const std::exception& ex) {  // LCOV_EXCL_START
        RpcLogError(RPC_DISCOVERY, ReturnMessage::SERIALIZE_FAILED, "serialize find message fail" << ex.what());
        return ReturnMessage::SERIALIZE_FAILED;
    }  // LCOV_EXCL_STOP

    ret = this->send_message(scdr, RpcDiscoveryType::FIND);
    if (ret != ReturnMessage::OK) {
        return ret;
    }

    return ReturnMessage::OK;
}

int32_t RpcDiscoveryProxy::send_heartbeat(RpcHeartbeatMessage* heartbeat_info) {
    int32_t ret = 0;

    if (heartbeat_info == nullptr) {
        return ReturnMessage::BAD_PARAMETER;
    }

    vbsutil::ecdr::FastBuffer cdrBuffer;
    vbsutil::ecdr::Cdr scdr(cdrBuffer);

    scdr.jump(MSG_HEADER_SIZE);

    try {
        heartbeat_info->serialize(scdr);
    } catch (const std::exception& ex) {  // LCOV_EXCL_START
        RpcLogError(RPC_DISCOVERY, ReturnMessage::SERIALIZE_FAILED, "serialize heartbeat message fail" << ex.what());
        return ReturnMessage::SERIALIZE_FAILED;
    }  // LCOV_EXCL_STOP

    ret = this->send_message(scdr, RpcDiscoveryType::HEARTBEAT);
    if (ret != ReturnMessage::OK) {
        return ret;
    }

    return ReturnMessage::OK;
}

void RpcDiscoveryProxy::discovery_entry(char* buffer, uint32_t length, AddressInfo address_info) {
    RpcHeader header;

    vbsutil::ecdr::FastBuffer cdrBuffer(buffer, length);
    vbsutil::ecdr::Cdr dcdr(cdrBuffer);

    RpcLogInfo(RPC_DISCOVERY, "proxy recv message from address: " << address_info.address);

    try {
        header.deserialize(dcdr);
    } catch (const std::exception& ex) {  // LCOV_EXCL_START
        RpcLogError(RPC_DISCOVERY, ReturnMessage::DESERIALIZE_FAILED, "deserialize header fail: " << ex.what());
        return;
    }  // LCOV_EXCL_STOP

    if (header.magic_num != RPCHEAD_MAGICNUM) {
        RpcLogError(RPC_DISCOVERY, ReturnMessage::MESSAGE_ERROR, "invalid header magic number");
        return;
    }

    switch (header.msg_type) {
        case RPC_MSG_OFFER_SERVICE:
            handle_offer(dcdr);
            break;
        case RPC_MSG_FAIL:
            handle_fail(dcdr);
            break;
        default:
            RpcLogError(RPC_DISCOVERY, ReturnMessage::MESSAGE_ERROR,
                        "invalid header message type: " << header.msg_type);
            break;
    }
}

void RpcDiscoveryProxy::handle_offer(vbsutil::ecdr::Cdr& dcdr) {
    discovery_callback cb = nullptr;
    RpcOfferMessage offer_info;

    try {
        offer_info.deserialize(dcdr);
    } catch (const std::exception& ex) {  // LCOV_EXCL_START
        RpcLogError(RPC_DISCOVERY, ReturnMessage::DESERIALIZE_FAILED, "deserialize offer message fail: " << ex.what());
        return;
    }  // LCOV_EXCL_STOP

    std::string interface_name = offer_info.interface_name;

    m_cb_table_mutex.lock();

    if (m_cb_table.count(interface_name) == 0) {
        m_cb_table_mutex.unlock();
        RpcLogError(RPC_DISCOVERY, ReturnMessage::ILLEGAL_OPERATION, "no callback is registered: " << interface_name);
        return;
    }

    cb = m_cb_table[interface_name];

    m_cb_table.erase(interface_name);

    m_cb_table_mutex.unlock();

    cb(RpcDiscoveryType::OFFER, &offer_info);
}

//consider server fail in the future?
void RpcDiscoveryProxy::handle_fail(vbsutil::ecdr::Cdr& dcdr) {
    discovery_callback cb = nullptr;
    RpcFailMessage fail_info;

    try {
        fail_info.deserialize(dcdr);
    } catch (const std::exception& ex) {  // LCOV_EXCL_START
        RpcLogError(RPC_DISCOVERY, ReturnMessage::DESERIALIZE_FAILED, "deserialize fail message fail: " << ex.what());
        return;
    }  // LCOV_EXCL_STOP

    std::string interface_name = fail_info.interface_name;

    m_cb_table_mutex.lock();

    if (m_cb_table.count(interface_name) == 0) {
        m_cb_table_mutex.unlock();
        RpcLogError(RPC_DISCOVERY, ReturnMessage::ILLEGAL_OPERATION, "no callback is registered: " << interface_name);
        return;
    }

    cb = m_cb_table[interface_name];

    m_cb_table_mutex.unlock();

    cb(RpcDiscoveryType::FAIL, &fail_info);
}

int32_t RpcDiscoveryProxy::send_message(vbsutil::ecdr::Cdr& scdr, RpcDiscoveryType type) {
    int32_t ret = 0;
    int32_t msg_type = 0;
    uint32_t msg_len = 0;

    switch (type) {
        case RpcDiscoveryType::REGISTER:
            msg_type = RPC_MSG_REGISTER_SERVICE;
            break;
        case RpcDiscoveryType::UNREGISTER:
            msg_type = RPC_MSG_UNREGISTER_SERVICE;
            break;
        case RpcDiscoveryType::FIND:
            msg_type = RPC_MSG_FIND_SERVICE;
            break;
        case RpcDiscoveryType::HEARTBEAT:
            msg_type = RPC_MSG_HEARTBEAT;
            break;
        default:
            RpcLogError(RPC_DISCOVERY, ReturnMessage::ILLEGAL_OPERATION, "invalid operation in discovery proxy");
            return ReturnMessage::ILLEGAL_OPERATION;
    }

    msg_len = scdr.getSerializedDataLength();

    RpcHeader header(RPCHEAD_MAGICNUM, msg_type, 0, msg_len - MSG_HEADER_SIZE);

    scdr.reset();

    try {
        header.serialize(scdr);
    } catch (const std::exception& ex) {  // LCOV_EXCL_START
        RpcLogError(RPC_DISCOVERY, ReturnMessage::SERIALIZE_FAILED, "serialize header fail: " << ex.what());
        return ReturnMessage::SERIALIZE_FAILED;
    }  // LCOV_EXCL_STOP

    ret = m_transport->send(scdr.getBufferPointer(), msg_len, m_remote_address);
    if (ret != ReturnMessage::OK) {
        RpcLogError(RPC_DISCOVERY, ret, "send fail:" << m_remote_address);
        return ret;
    }

    return ReturnMessage::OK;
}

bool RpcDiscoveryProxy::is_available() {
    return m_transport->is_available();
}

}  // namespace rpc
}  // namespace vbs
