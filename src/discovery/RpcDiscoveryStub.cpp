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
#include <utils/RpcScheduler.h>
#include <utils/Utilities.h>
#include "RpcDiscoveryStub.h"
#if !defined(_WIN32)
#include "../transports/UDSDiscoveryTransport.h"
#endif
#include "../transports/RTPSDiscoveryTransport.h"

namespace vbs {
namespace rpc {

RpcDiscoveryStub::RpcDiscoveryStub()
    : m_find_cb(nullptr),
      m_offer_cb(nullptr),
      m_stop_offer_cb(nullptr),
#if !defined(_WIN32)
      m_uds_transport(nullptr),
#endif
      m_rtps_transport(nullptr),
      m_scheduler(nullptr) {
}

RpcDiscoveryStub::~RpcDiscoveryStub() {}

int32_t RpcDiscoveryStub::run(find_callback find_func, offer_callback offer_func, stop_offer_callback stop_offer_func,
                              const std::string& local_address) {
    int32_t ret = 0;

    if (local_address == "") {
        m_local_address = RPC_MANAGER_PATH;
    } else {
        m_local_address = local_address + "R";
    }

    m_find_cb = std::move(find_func);
    m_offer_cb = std::move(offer_func);
    m_stop_offer_cb = std::move(stop_offer_func);

    ret = this->set_UDSTransport();
    if (ret != ReturnMessage::OK) {  // LCOV_EXCL_START
        this->remove_AllTransport();
        RpcLogError(RPC_DISCOVERY, ret, "set UDS transport fail");
        return ret;
    }  // LCOV_EXCL_STOP

    ret = this->set_RTPSTransport();
    if (ret != ReturnMessage::OK) {
        this->remove_AllTransport();
        RpcLogError(RPC_DISCOVERY, ret, "set RTPS transport fail");
        return ret;
    }

    try {
        m_scheduler = new RpcScheduler();
        m_scheduler->run();
    } catch (...) {  // LCOV_EXCL_START
        RpcLogError(RPC_DISCOVERY, ReturnMessage::INITIALIZE_ERROR, "create rpc scheduler fail");
        return ReturnMessage::INITIALIZE_ERROR;
    }  // LCOV_EXCL_STOP

    // return time_id, currently not use
    m_scheduler->schedule(std::bind(&RpcDiscoveryStub::check_health, this), RPC_HEALTH_CHECK_TIME_INTERVAL);

    return ReturnMessage::OK;
}

void RpcDiscoveryStub::stop() {
    if (m_scheduler != nullptr) {
        m_scheduler->stop();
        delete m_scheduler;
        m_scheduler = nullptr;
    }

    this->remove_AllTransport();
}

int32_t RpcDiscoveryStub::update_service(RpcOfferMessage* offer_info) {
    int32_t ret = 0;

    std::unique_lock<std::mutex> lock(m_listening_mutex);

    if (m_listening_table.count(offer_info->interface_name) == 0) {
        return ReturnMessage::OK;  //not found is ok
    }

    ret = this->offer_service(offer_info, m_listening_table[offer_info->interface_name]);
    if (ret != ReturnMessage::OK) {  // LCOV_EXCL_START
        RpcLogError(RPC_DISCOVERY, ret, "offer service fail");
        return ret;
    }  // LCOV_EXCL_STOP

    m_listening_table.erase(offer_info->interface_name);

    return ReturnMessage::OK;
}

int32_t RpcDiscoveryStub::set_UDSTransport() {
#if !defined(_WIN32)
    int32_t ret = 0;

    try {
        m_uds_transport = new transport::UDSDiscoveryTransport(m_local_address);
    } catch (...) {  // LCOV_EXCL_START
        RpcLogError(RPC_DISCOVERY, ReturnMessage::INITIALIZE_ERROR, "create UDS transport fail: " << m_local_address);
        return ReturnMessage::INITIALIZE_ERROR;
    }  // LCOV_EXCL_STOP

    ret = m_uds_transport->run(std::bind(&RpcDiscoveryStub::discovery_entry, this, std::placeholders::_1,
                                         std::placeholders::_2, std::placeholders::_3));
    if (ret != ReturnMessage::OK) {  // LCOV_EXCL_START
        delete m_uds_transport;
        m_uds_transport = nullptr;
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

int32_t RpcDiscoveryStub::set_RTPSTransport() {
    int32_t ret = 0;

    std::string topic_name(RPC_DISCOVERY_TOPIC_NAME_PREFIX + std::to_string(get_host_id()));

    try {
        m_rtps_transport = new transport::RTPSDiscoveryTransport(topic_name, transport::RTPSTransportRole::REPLIER);
    } catch (...) {  // LCOV_EXCL_START
        RpcLogError(RPC_DISCOVERY, ReturnMessage::INITIALIZE_ERROR, "create RTPS transport fail: " << topic_name);
        return ReturnMessage::INITIALIZE_ERROR;
    }  // LCOV_EXCL_STOP

    ret = m_rtps_transport->run(std::bind(&RpcDiscoveryStub::discovery_entry, this, std::placeholders::_1,
                                          std::placeholders::_2, std::placeholders::_3));
    if (ret != ReturnMessage::OK) {  // LCOV_EXCL_START
        delete m_rtps_transport;
        m_rtps_transport = nullptr;
        RpcLogError(RPC_DISCOVERY, ret, "run RTPS transport fail: " << topic_name);
        return ret;
    }  // LCOV_EXCL_STOP

    RpcLogInfo(RPC_DISCOVERY, "set RTPS transport success: " << topic_name);

    return ReturnMessage::OK;
}

void RpcDiscoveryStub::remove_AllTransport() {
#if !defined(_WIN32)
    if (m_uds_transport != nullptr) {
        m_uds_transport->stop();
        delete m_uds_transport;
        m_uds_transport = nullptr;
    }
#endif
    if (m_rtps_transport != nullptr) {
        m_rtps_transport->stop();
        delete m_rtps_transport;
        m_rtps_transport = nullptr;
    }
}

void RpcDiscoveryStub::discovery_entry(char* buffer, uint32_t length, AddressInfo address_info) {
    RpcHeader header;

    vbsutil::ecdr::FastBuffer cdrBuffer(buffer, length);
    vbsutil::ecdr::Cdr dcdr(cdrBuffer);

    RpcLogInfo(RPC_DISCOVERY, "stub recv message from address: " << address_info.address);

    try {
        header.deserialize(dcdr);
    } catch (const std::exception& ex) {  // LCOV_EXCL_START
        RpcLogError(RPC_DISCOVERY, ReturnMessage::DESERIALIZE_FAILED, "deserialize header fail: " << ex.what());
        return;
    }  // LCOV_EXCL_STOP

    if (header.magic_num != RPCHEAD_MAGICNUM) {  // LCOV_EXCL_START
        RpcLogError(RPC_DISCOVERY, ReturnMessage::MESSAGE_ERROR, "invalid header magic number");
        return;
    }  // LCOV_EXCL_STOP

    switch (header.msg_type) {
        case RPC_MSG_REGISTER_SERVICE:
            this->handle_register(dcdr);
            break;
        case RPC_MSG_UNREGISTER_SERVICE:
            this->handle_unregister(dcdr);
            break;
        case RPC_MSG_FIND_SERVICE:
            this->handle_find(dcdr, address_info);
            break;
        case RPC_MSG_HEARTBEAT:
            this->handle_heartbeat(dcdr);
            break;
        default:  // LCOV_EXCL_START
            RpcLogError(RPC_DISCOVERY, ReturnMessage::MESSAGE_ERROR, "invalid header message type" << header.msg_type);
            break;  // LCOV_EXCL_STOP
    }
}

void RpcDiscoveryStub::handle_find(vbsutil::ecdr::Cdr& dcdr, AddressInfo& address_info) {
    int32_t ret = 0;

    RpcFindMessage find_info;
    RpcOfferMessage offer_info;

    try {
        find_info.deserialize(dcdr);
    } catch (const std::exception& ex) {  // LCOV_EXCL_START
        RpcLogError(RPC_DISCOVERY, ReturnMessage::DESERIALIZE_FAILED, "deserialize find message fail: " << ex.what());
        return;
    }  // LCOV_EXCL_STOP

    ret = m_find_cb(find_info, offer_info);
    if (ret != ReturnMessage::OK) {
        m_listening_mutex.lock();
        m_listening_table[find_info.interface_name] = address_info;
        m_listening_mutex.unlock();
        RpcFailMessage fail_info(find_info.interface_name, ReturnMessage::INTERFACE_NOT_FOUND);
        ret = this->handle_fail(&fail_info, address_info);
        if (ret != ReturnMessage::OK) {
            RpcLogError(RPC_DISCOVERY, ret, "handle fail fail");
        }
    } else {
        ret = this->offer_service(&offer_info, address_info);
        if (ret != ReturnMessage::OK) {
            RpcLogError(RPC_DISCOVERY, ret, "offer service fail");
        }
    }
}

void RpcDiscoveryStub::handle_register(vbsutil::ecdr::Cdr& dcdr) {
    int32_t ret = 0;
    RpcOfferMessage offer_info;

    try {
        offer_info.deserialize(dcdr);
    } catch (const std::exception& ex) {  // LCOV_EXCL_START
        RpcLogError(RPC_DISCOVERY, ReturnMessage::DESERIALIZE_FAILED,
                    "deserialize register message fail: " << ex.what());
        return;
    }  // LCOV_EXCL_STOP

    ret = m_offer_cb(offer_info);
    if (ret != ReturnMessage::OK) {  // LCOV_EXCL_START
        RpcLogError(RPC_DISCOVERY, ret, "call user offer callback fail");
        return;
    }  // LCOV_EXCL_STOP

    m_health_mutex.lock();
    m_health_table[offer_info.interface_name] = RpcHealthStatus::HEALTHY;
    m_health_mutex.unlock();

    ret = this->update_service(&offer_info);
    if (ret != ReturnMessage::OK) {
        RpcLogError(RPC_DISCOVERY, ret, "update service fail");
    }
}

void RpcDiscoveryStub::handle_unregister(vbsutil::ecdr::Cdr& dcdr) {
    int32_t ret = 0;
    RpcStopOfferMessage stop_offer_info;

    try {
        stop_offer_info.deserialize(dcdr);
    } catch (const std::exception& ex) {  // LCOV_EXCL_START
        RpcLogError(RPC_DISCOVERY, ReturnMessage::DESERIALIZE_FAILED,
                    "deserialize unregister message fail: " << ex.what());
        return;
    }  // LCOV_EXCL_STOP

    ret = m_stop_offer_cb(stop_offer_info);
    if (ret != ReturnMessage::OK) {
        RpcLogError(RPC_DISCOVERY, ret, "call user offer callback fail");
    }

    m_health_mutex.lock();
    m_health_table.erase(stop_offer_info.interface_name);
    m_health_mutex.unlock();
}

void RpcDiscoveryStub::handle_heartbeat(vbsutil::ecdr::Cdr& dcdr) {
    RpcHeartbeatMessage heartbeat_info;

    try {
        heartbeat_info.deserialize(dcdr);
    } catch (const std::exception& ex) {  // LCOV_EXCL_START
        RpcLogError(RPC_DISCOVERY, ReturnMessage::DESERIALIZE_FAILED,
                    "deserialize heartbeat message fail: " << ex.what());
        return;
    }  // LCOV_EXCL_STOP

    m_health_mutex.lock();
    for (std::string interface_name : heartbeat_info.interface_array) {
        if (m_health_table.count(interface_name) != 0) {
            m_health_table[interface_name] = RpcHealthStatus::HEALTHY;
            RpcLogInfo(RPC_DISCOVERY, "health status update to healthy: " << interface_name);
        }
    }
    m_health_mutex.unlock();
}

int32_t RpcDiscoveryStub::handle_fail(RpcFailMessage* fail_info, AddressInfo& address_info) {
    int32_t ret = 0;

    vbsutil::ecdr::FastBuffer cdrBuffer;
    vbsutil::ecdr::Cdr scdr(cdrBuffer);

    scdr.jump(MSG_HEADER_SIZE);

    try {
        fail_info->serialize(scdr);
    } catch (const std::exception& ex) {  // LCOV_EXCL_START
        RpcLogError(RPC_DISCOVERY, ReturnMessage::SERIALIZE_FAILED,
                    "discovery stub serialize error message fail" << ex.what());
        return ReturnMessage::SERIALIZE_FAILED;
    }  // LCOV_EXCL_STOP

    //TODO, FIXME, currently not consider server register fail
    ret = this->send_message(scdr, RpcDiscoveryType::FAIL, address_info);
    if (ret != ReturnMessage::OK) {
        return ret;
    }

    return ReturnMessage::OK;
}

int32_t RpcDiscoveryStub::stop_offer_service(RpcStopOfferMessage* stop_offer_info, AddressInfo& address_info) {
    (void)stop_offer_info;
    (void)address_info;

    //NOT IMPLEMENT, reservered, since we do not record the clients' pathed when they find service

    return ReturnMessage::OK;
}

int32_t RpcDiscoveryStub::offer_service(RpcOfferMessage* offer_info, AddressInfo& address_info) {
    int32_t ret = 0;

    vbsutil::ecdr::FastBuffer cdrBuffer;
    vbsutil::ecdr::Cdr scdr(cdrBuffer);

    scdr.jump(MSG_HEADER_SIZE);

    try {
        offer_info->serialize(scdr);
    } catch (const std::exception& ex) {  // LCOV_EXCL_START
        RpcLogError(RPC_DISCOVERY, ReturnMessage::SERIALIZE_FAILED, "serialize offer message fail" << ex.what());
        return ReturnMessage::SERIALIZE_FAILED;
    }  // LCOV_EXCL_STOP

    ret = this->send_message(scdr, RpcDiscoveryType::OFFER, address_info);
    if (ret != ReturnMessage::OK) {
        return ret;
    }

    return ReturnMessage::OK;
}

int32_t RpcDiscoveryStub::send_message(vbsutil::ecdr::Cdr& scdr, RpcDiscoveryType type, AddressInfo& address_info) {
    int32_t ret = 0;
    int32_t msg_type = 0;
    uint32_t msg_len = 0;

    switch (type) {
        case RpcDiscoveryType::OFFER:
            msg_type = RPC_MSG_OFFER_SERVICE;
            break;
        case RpcDiscoveryType::FAIL:
            msg_type = RPC_MSG_FAIL;
            break;
        default:  // LCOV_EXCL_START
            RpcLogError(RPC_DISCOVERY, ReturnMessage::ILLEGAL_OPERATION, "invalid operation in discovery stub");
            return ReturnMessage::ILLEGAL_OPERATION;  // LCOV_EXCL_STOP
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

    if (address_info.type == TransportType::UDS) {
#if !defined(_WIN32)
        ret = m_uds_transport->send(scdr.getBufferPointer(), msg_len, address_info.address);
#else
        RpcLogError(RPC_DISCOVERY, ReturnMessage::TRANSPORT_ERROR, "UDS transport is not supported on Windows");
        return ReturnMessage::TRANSPORT_ERROR;
#endif
    } else if (address_info.type == TransportType::RTPS) {
        ret = m_rtps_transport->send(scdr.getBufferPointer(), msg_len, address_info.address);
    }
    if (ret != ReturnMessage::OK) {  // LCOV_EXCL_START
        RpcLogError(RPC_DISCOVERY, ret, "send fail");
        return ret;
    }  // LCOV_EXCL_STOP

    return ReturnMessage::OK;
}

void RpcDiscoveryStub::check_health() {
    std::unique_lock<std::mutex> lock(m_health_mutex);

    for (auto it = m_health_table.begin(); it != m_health_table.end();) {
        if (it->second == RpcHealthStatus::HEALTHY) {
            it->second = RpcHealthStatus::UNHEALTHY;
        } else {  //DIED
            RpcLogInfo(RPC_DISCOVERY, "heartbeat erase: " << it->first);
            RpcStopOfferMessage stop_offer_info(it->first);
            m_stop_offer_cb(stop_offer_info);
            it = m_health_table.erase(it);
            continue;
        }
        it++;
    }

    return;
}

}  // namespace rpc
}  // namespace vbs
