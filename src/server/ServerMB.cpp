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

#include <ecdr/Cdr.h>
#include <utils/RpcLog.h>
#include <utils/RpcReturnCode.hpp>
#include <utils/Utilities.h>
#include <utils/RpcScheduler.h>
#include <server/RpcServerBase.h>
#include "ServerMB.h"
#include "RpcServerStruct.h"
#include "RpcServerTransportManager.h"
#include "../discovery/RpcDiscoveryProxy.h"

namespace vbs {
namespace rpc {

extern RpcDiscoveryProxy discovery_proxy;

namespace server {

ServerMB::ServerMB(std::string service_name)
    : service_name(std::move(service_name)),
      transport_manager(nullptr),
      m_discovery_proxy(nullptr),
      m_scheduler(nullptr) {}

ServerMB::~ServerMB() {}

int32_t ServerMB::run(uint32_t trans_type, const std::string& ip_address, uint32_t threadpool_size, bool discovery,
                      const std::string& remote_address, uint32_t discovery_trans_type) {
    int32_t ret = 0;

    try {
        transport_manager = new RpcServerTransportManager(this);
    } catch (...) {  // LCOV_EXCL_START
        RpcLogError(RPC_SERVER, ReturnMessage::INITIALIZE_ERROR, "create transport manager fail");
        return ReturnMessage::INITIALIZE_ERROR;
    }  // LCOV_EXCL_STOP

    ret = transport_manager->run(trans_type, ip_address, threadpool_size);
    if (ret != ReturnMessage::OK) {
        delete transport_manager;
        transport_manager = nullptr;
        RpcLogError(RPC_SERVER, ret, "run transport manager fail");
        return ret;
    }

    ret = this->enable_discovery(discovery, remote_address, discovery_trans_type);
    if (ret != ReturnMessage::OK) {
        RpcLogError(RPC_SERVER, ret, "enable discovery fail");
        transport_manager->stop();
        delete transport_manager;
        transport_manager = nullptr;
        return ret;
    }

    return ReturnMessage::OK;
}

void ServerMB::stop() {

    this->stop_discovery();

    if (transport_manager != nullptr) {
        transport_manager->stop();
        delete transport_manager;
        transport_manager = nullptr;
    }
}

int32_t ServerMB::enable_discovery(bool discovery, const std::string& remote_address, uint32_t discovery_trans_type) {
    int32_t ret = 0;

    if (!discovery) {
        return ReturnMessage::OK;
    }

    m_discovery_proxy = &discovery_proxy;

    ret = m_discovery_proxy->run(static_cast<TransportType>(discovery_trans_type), remote_address);
    if (ret != ReturnMessage::OK) {
        RpcLogError(RPC_SERVER, ret, "routing proxy run fail");
        m_discovery_proxy = nullptr;
        return ret;
    }

    m_scheduler = new RpcScheduler();

    m_scheduler->run();

    m_scheduler->schedule(std::bind(&ServerMB::discovery_handle, this), 5000);

    return ReturnMessage::OK;
}

void ServerMB::stop_discovery() {
    if (m_scheduler != nullptr) {
        m_scheduler->stop();
        delete m_scheduler;
        m_scheduler = nullptr;
    }

    if (m_discovery_proxy != nullptr) {
        m_discovery_proxy->stop();
        m_discovery_proxy = nullptr;
    }
}

int32_t ServerMB::add_server(RpcServerBase* srv) {
    //if transport recv request here, it will return server not found if
    this->MB_mutex.lock();

    if (this->srv_table.count(srv->interface_name) != 0) {
        this->MB_mutex.unlock();
        RpcLogError(RPC_SERVER, ReturnMessage::ALREADY_INUSE, "interface " << srv->interface_name << " already exists");
        return ReturnMessage::ALREADY_INUSE;
    }

    this->srv_table[srv->interface_name] = srv;

    this->MB_mutex.unlock();

    if (m_discovery_proxy != nullptr) {
        (void)register_server(srv);
    }

    return ReturnMessage::OK;
}

void ServerMB::remove_server(RpcServerBase* srv) {
    {
        std::unique_lock<std::mutex> lk(this->MB_mutex);
        while (srv->cur_req_cnt != 0) {
            this->MB_cv.wait(lk);
        }
        this->srv_table.erase(srv->interface_name);
    }

    if (m_discovery_proxy != nullptr) {
        (void)unregister_server(srv);
    }
}

int32_t ServerMB::register_server(RpcServerBase* srv) {
    int32_t ret = 0;
    uint32_t host_id = 0;
    uint32_t trans_type = 0;
    std::string ip_address;

    host_id = get_host_id();
    trans_type = transport_manager->get_transport_type();
    ip_address = transport_manager->get_ip_address();

    RpcOfferMessage offer_info(srv->interface_name, this->service_name, host_id, std::move(ip_address), trans_type);

    ret = m_discovery_proxy->register_service(&offer_info);
    if (ret != ReturnMessage::OK) {
        RpcLogError(RPC_SERVER, ret, "discovery proxy register service fail");
        return ret;
    }

    srv->discovery_registered = 1;

    return ReturnMessage::OK;
}

void ServerMB::unregister_server(RpcServerBase* srv) {
    int32_t ret = 0;

    RpcStopOfferMessage stop_offer_info(srv->interface_name);

    ret = m_discovery_proxy->unregister_service(&stop_offer_info);
    if (ret != ReturnMessage::OK) {
        RpcLogError(RPC_SERVER, ret, "discovery proxy unregister service fail");
    }

    srv->discovery_registered = 0;
}

void ServerMB::discovery_handle() {
    int32_t ret = 0;
    std::vector<std::string> heartbeat_array;
    std::vector<RpcServerBase*> register_array;

    MB_mutex.lock();

    for (const auto& pair : srv_table) {
        if (pair.second->discovery_registered == 0) {
            register_array.emplace_back(pair.second);
        } else {
            heartbeat_array.emplace_back(pair.first);
        }
    }

    MB_mutex.unlock();

    // for those server who already call register but at that time
    // Routing Manager is not avaiable
    //TODO, FIXME: what about unregister server fail? use heartbeat?
    for (RpcServerBase* srv : register_array) {
        this->register_server(srv);
    }

    RpcHeartbeatMessage heartbeat_info(std::move(heartbeat_array));

    ret = m_discovery_proxy->send_heartbeat(&heartbeat_info);
    if (ret != ReturnMessage::OK) {
        RpcLogError(RPC_SERVER, ret, "discovery proxy send heartbeat fail");
    } else {
        RpcLogInfo(RPC_SERVER, "discovery proxy send heartbeat success");
    }
}

void ServerMB::service_entry(char* header_buffer, uint32_t conn_id, uint32_t req_id, const std::string& session_id) {
    int32_t ret = 0;
    size_t dataToRead = 0;
    char* body_buffer = nullptr;

    RpcHeader header;
    RequestMode req_mode;

    vbsutil::ecdr::FastBuffer header_cdrBuffer(header_buffer, MSG_HEADER_SIZE);
    vbsutil::ecdr::Cdr header_dcdr(header_cdrBuffer);

    try {
        header.deserialize(header_dcdr);
    } catch (const std::exception& ex) {  // LCOV_EXCL_START
        RpcLogError(RPC_SERVER, ReturnMessage::DESERIALIZE_FAILED, "deserialize header fail: " << ex.what());
    }  // LCOV_EXCL_STOP

    RpcLogInfo(RPC_SERVER, "server recv request, session id: " << session_id << ", msg_type: " << header.msg_type
                                                               << ", conn_id: " << conn_id << ", req_id: " << req_id);

    body_buffer = new char[header.body_len];

    dataToRead = static_cast<size_t>(header.body_len);

    ret = transport_manager->sync_recv(session_id, body_buffer, dataToRead, dataToRead);
    if (ret != ReturnMessage::OK) {
        if (ret == ReturnMessage::CONNECTION_CLOSE) {
            this->disconnection_handle(conn_id, session_id);
        }
        delete[] body_buffer;
        return;
    }

    // header.print_header();

    vbsutil::ecdr::FastBuffer cdrBuffer(body_buffer, dataToRead);
    vbsutil::ecdr::Cdr dcdr(cdrBuffer);

    if (header.magic_num != RPCHEAD_MAGICNUM) {
        RpcLogError(RPC_SERVER, ReturnMessage::MESSAGE_ERROR, "invalid header magic number");  // LCOV_EXCL_START
        delete[] body_buffer;
        return;
    }  // LCOV_EXCL_STOP

    if (header.msg_type == RPC_MSG_NORM_REQ) {
        req_mode = RequestMode::SYNC;
    } else if (header.msg_type == RPC_MSG_STREAM_REQ || header.msg_type == RPC_MSG_STREAM_STOP) {
        req_mode = RequestMode::ASYNC;
    } else if (header.msg_type == RPC_MSG_FIRE_FORGET) {
        req_mode = RequestMode::FIRE_AND_FORGET;
    } else if (header.msg_type == RPC_MSG_EVENT) {
        req_mode = RequestMode::EVENT;
    } else if (header.msg_type == RPC_MSG_EVENT_RESET) {
        req_mode = RequestMode::RESET;
    } else if (header.msg_type == RPC_MSG_HEARTBEAT) {
        request_handler req_handler(header.sn, session_id);
        ret = this->heartbeat_exit(req_handler);
        if (ret != ReturnMessage::OK) {
            RpcLogError(RPC_SERVER, ret, "reply heartbeat fail");
        }
        delete[] body_buffer;
        return;
    } else if (header.msg_type == RPC_MSG_OFFLINE) {
        this->offline_handle(dcdr, conn_id);
        delete[] body_buffer;
        return;
    } else {
        RpcLogError(RPC_SERVER, ReturnMessage::MESSAGE_ERROR, "invalid header message type");  // LCOV_EXCL_START
        delete[] body_buffer;
        return;  // LCOV_EXCL_STOP
    }

    request_handler req_handler(header.sn, req_id, req_mode, session_id);

    this->request_handle(dcdr, conn_id, req_handler);

    delete[] body_buffer;
}

void ServerMB::service_entry(char* buffer, uint32_t body_len, uint32_t conn_id, uint32_t req_id,
                             const std::string& session_id) {
    int32_t ret = 0;

    RpcHeader header;
    RequestMode req_mode;

    RpcLogInfo(RPC_SERVER, "server recv request, session id: " << session_id << ", msg_type: " << header.msg_type
                                                               << ", conn_id: " << conn_id << ", req_id: " << req_id);

    vbsutil::ecdr::FastBuffer cdrBuffer(buffer, body_len);
    vbsutil::ecdr::Cdr dcdr(cdrBuffer);

    try {
        header.deserialize(dcdr);
    } catch (const std::exception& ex) {  // LCOV_EXCL_START
        RpcLogError(RPC_SERVER, ReturnMessage::DESERIALIZE_FAILED, "deserialize header fail: " << ex.what());
    }  // LCOV_EXCL_STOP

    // header.print_header();

    if (header.magic_num != RPCHEAD_MAGICNUM) {
        RpcLogError(RPC_SERVER, ReturnMessage::MESSAGE_ERROR,
                    "invalid header magic number: " << header.magic_num);  // LCOV_EXCL_START
        return;
    }  // LCOV_EXCL_STOP

    if (header.msg_type == RPC_MSG_NORM_REQ) {
        req_mode = RequestMode::SYNC;
    } else if (header.msg_type == RPC_MSG_STREAM_REQ || header.msg_type == RPC_MSG_STREAM_STOP) {
        req_mode = RequestMode::ASYNC;
    } else if (header.msg_type == RPC_MSG_FIRE_FORGET) {
        req_mode = RequestMode::FIRE_AND_FORGET;
    } else if (header.msg_type == RPC_MSG_EVENT) {
        req_mode = RequestMode::EVENT;
    } else if (header.msg_type == RPC_MSG_EVENT_RESET) {
        req_mode = RequestMode::RESET;
    } else if (header.msg_type == RPC_MSG_HEARTBEAT) {
        request_handler req_handler(header.sn, session_id);
        ret = this->heartbeat_exit(req_handler);
        if (ret != ReturnMessage::OK) {
            RpcLogError(RPC_SERVER, ret, "reply heartbeat fail");
        }
        return;
    } else if (header.msg_type == RPC_MSG_OFFLINE) {
        this->offline_handle(dcdr, conn_id);
        return;
    } else {
        RpcLogError(RPC_SERVER, ReturnMessage::MESSAGE_ERROR, "invalid header message type");  // LCOV_EXCL_START
        return;                                                                                // LCOV_EXCL_STOP
    }

    request_handler req_handler(header.sn, req_id, req_mode, session_id);

    this->request_handle(dcdr, conn_id, req_handler);
}

void ServerMB::request_handle(vbsutil::ecdr::Cdr& dcdr, uint32_t conn_id, request_handler& req_handler) {
    int32_t ret = 0;
    RpcServerBase* srv = nullptr;

    std::string interface_name;
    std::string operation_name;

    try {
        dcdr.deserialize(interface_name);
        dcdr.deserialize(operation_name);
    } catch (const std::exception& ex) {  // LCOV_EXCL_START
        RpcLogError(RPC_SERVER, ReturnMessage::DESERIALIZE_FAILED, "service deserialize names fail: " << ex.what());
        return;
    }  // LCOV_EXCL_STOP

    this->MB_mutex.lock();

    if (this->srv_table.count(interface_name) == 0 || this->srv_table[interface_name]->freezed == 1) {
        this->MB_mutex.unlock();
        RpcLogWarning(RPC_SERVER, "server does not exist:" << interface_name);
        this->error_handle(req_handler, ReturnMessage::INTERFACE_NOT_FOUND, std::move(interface_name),
                           std::move(operation_name));
        return;
    }

    srv = this->srv_table[interface_name];

    srv->cur_req_cnt++;

    this->MB_mutex.unlock();

    // this server will not stopped until return from handle since cur_req_cnt is not zero.

    ret = srv->handle(dcdr, conn_id, req_handler, operation_name);
    if (ret != ReturnMessage::OK && ret != ReturnMessage::SEND_FAILED) {
        this->error_handle(req_handler, ret, std::move(interface_name), std::move(operation_name));
    }

    this->MB_mutex.lock();
    srv->cur_req_cnt--;
    this->MB_cv.notify_all();
    this->MB_mutex.unlock();
}

int32_t ServerMB::service_exit(vbsutil::ecdr::Cdr& scdr, request_handler& req_handler, int32_t ret_val, int8_t end_flag,
                               int8_t error_flag) {
    int32_t ret = 0;
    int32_t msg_type = 0;
    uint32_t msg_len = 0;

    RpcTrailer trailer(ret_val, RPCTAIL_MAGICNUM);

    try {
        trailer.serialize(scdr);
    } catch (const std::exception& ex) {  // LCOV_EXCL_START
        RpcLogError(RPC_SERVER, ReturnMessage::SERIALIZE_FAILED, "service serialize trailer fail: " << ex.what());
        return ReturnMessage::SERIALIZE_FAILED;
    }  // LCOV_EXCL_STOP

    if (req_handler.req_mode == RequestMode::ASYNC) {
        msg_type = (end_flag == 1) ? RPC_MSG_STREAM_STOP : RPC_MSG_STREAM_RES;
    } else if (req_handler.req_mode == RequestMode::EVENT || req_handler.req_mode == RequestMode::RESET) {
        msg_type = RPC_MSG_EVENT_ACK;
    } else {
        msg_type = RPC_MSG_NORM_RES;
    }

    if (error_flag == 1) {
        msg_type = RPC_MSG_FAIL;
    }

    msg_len = scdr.getSerializedDataLength();

    RpcHeader header(RPCHEAD_MAGICNUM, msg_type, req_handler.sn, msg_len - MSG_HEADER_SIZE);

    scdr.reset();

    try {
        header.serialize(scdr);
    } catch (const std::exception& ex) {  // LCOV_EXCL_START
        RpcLogError(RPC_SERVER, ReturnMessage::SERIALIZE_FAILED, "service serialize header fail: " << ex.what());
        return ReturnMessage::SERIALIZE_FAILED;
    }  // LCOV_EXCL_STOP

    RpcLogInfo(RPC_SERVER, "server send response, session id: " << req_handler.session_id << ", msg_type: " << msg_type
                                                                << ", req_id: " << req_handler.req_id);

    ret = transport_manager->sync_send(req_handler.session_id, scdr.getBufferPointer(), msg_len);
    if (ret != ReturnMessage::OK) {
        return ret;
    }

    return ReturnMessage::OK;
}

int32_t ServerMB::event_exit(vbsutil::ecdr::Cdr& scdr, request_handler& req_handler, uint32_t event_length) {
    int32_t ret = 0;
    uint32_t msg_len = 0;

    RpcTrailer trailer(0, RPCTAIL_MAGICNUM);

    try {
        trailer.serialize(scdr);
    } catch (const std::exception& ex) {  // LCOV_EXCL_START
        RpcLogError(RPC_SERVER, ReturnMessage::SERIALIZE_FAILED, "event serialize trailer fail: " << ex.what());
        return ReturnMessage::SERIALIZE_FAILED;
    }  // LCOV_EXCL_STOP

    msg_len = scdr.getSerializedDataLength();

    RpcHeader header(RPCHEAD_MAGICNUM, RPC_MSG_EVENT, req_handler.sn, msg_len - MSG_HEADER_SIZE);

    scdr.reset();

    try {
        header.serialize(scdr);
    } catch (const std::exception& ex) {  // LCOV_EXCL_START
        RpcLogError(RPC_SERVER, ReturnMessage::SERIALIZE_FAILED, "event serialize header fail: " << ex.what());
        return ReturnMessage::SERIALIZE_FAILED;
    }  // LCOV_EXCL_STOP

    RpcLogInfo(RPC_SERVER, "server send event, session id: " << req_handler.session_id);

    ret = transport_manager->async_send(req_handler.session_id, scdr.getBufferPointer(), msg_len);
    if (ret != ReturnMessage::OK) {
        return ret;
    }

    scdr.jump(event_length);

    return ReturnMessage::OK;
}

int32_t ServerMB::heartbeat_exit(request_handler& req_handler) {
    int32_t ret = 0;
    uint32_t msg_len = 0;

    vbsutil::ecdr::FastBuffer cdrBuffer;
    vbsutil::ecdr::Cdr scdr(cdrBuffer);

    scdr.jump(MSG_HEADER_SIZE);

    RpcTrailer trailer(0, RPCTAIL_MAGICNUM);

    try {
        trailer.serialize(scdr);
    } catch (const std::exception& ex) {  // LCOV_EXCL_START
        RpcLogError(RPC_SERVER, ReturnMessage::SERIALIZE_FAILED, "heartbeat serialize trailer fail: " << ex.what());
        return ReturnMessage::SERIALIZE_FAILED;
    }  // LCOV_EXCL_STOP

    msg_len = scdr.getSerializedDataLength();

    RpcHeader header(RPCHEAD_MAGICNUM, RPC_MSG_HEARTBEAT, req_handler.sn, msg_len - MSG_HEADER_SIZE);

    scdr.reset();

    try {
        header.serialize(scdr);
    } catch (const std::exception& ex) {  // LCOV_EXCL_START
        RpcLogError(RPC_SERVER, ReturnMessage::SERIALIZE_FAILED, "heartbeat serialize header fail: " << ex.what());
        return ReturnMessage::SERIALIZE_FAILED;
    }  // LCOV_EXCL_STOP

    RpcLogInfo(RPC_SERVER, "server send heartbeat, session id: " << req_handler.session_id);

    ret = transport_manager->sync_send(req_handler.session_id, scdr.getBufferPointer(), msg_len);
    if (ret != ReturnMessage::OK) {
        return ret;
    }

    return ReturnMessage::OK;
}

void ServerMB::error_handle(request_handler& req_handler, int32_t rpc_errno, std::string interface_name,
                            std::string operation_name) {
    (void)interface_name;
    (void)operation_name;

    int32_t error_number = 0;
    std::string error_message;
    char buffer[128];

    if (req_handler.req_mode == RequestMode::FIRE_AND_FORGET) {
        return;
    }

    if (rpc_errno == ReturnMessage::INTERFACE_NOT_FOUND) {
        error_number = rpc_errno;
        error_message = "interface not found";
    } else if (rpc_errno == ReturnMessage::OPERATION_NOT_FOUND) {
        error_number = rpc_errno;
        error_message = "operation not found";
    } else {
        error_number = ReturnMessage::SERVER_INTERNAL_ERROR;
        error_message = "server internal error";
    }

    vbsutil::ecdr::FastBuffer scdrBuffer(buffer, 128);
    vbsutil::ecdr::Cdr scdr(scdrBuffer);

    scdr.jump(MSG_HEADER_SIZE);

    try {
        // scdr.serialize(interface_name);
        // scdr.serialize(operation_name);
        scdr.serialize(error_number);
        scdr.serialize(error_message);
    } catch (const std::exception& ex) {  // LCOV_EXCL_START
        RpcLogError(RPC_SERVER, ReturnMessage::SERIALIZE_FAILED, "error message serialize header fail: " << ex.what());
        return;
    }  // LCOV_EXCL_STOP

    this->service_exit(scdr, req_handler, 0, 1, 1);
}

void ServerMB::disconnection_handle(uint32_t conn_id, const std::string& session_id) {
    RpcLogInfo(RPC_SERVER,
               "server manage block handle disconnection, session_id: " << session_id << ", conn_id: " << conn_id);

    MB_mutex.lock();
    for (const auto& srv_ins : this->srv_table) {
        srv_ins.second->close_connection(conn_id, false);
    }
    MB_mutex.unlock();
}

void ServerMB::offline_handle(vbsutil::ecdr::Cdr& dcdr, uint32_t conn_id) {
    std::string interface_name;

    try {
        dcdr.deserialize(interface_name);
    } catch (const std::exception& ex) {  // LCOV_EXCL_START
        RpcLogError(RPC_SERVER, ReturnMessage::DESERIALIZE_FAILED, "service deserialize names fail: " << ex.what());
    }  // LCOV_EXCL_STOP

    // check trailer if needed, erase conn_map if invalid

    this->MB_mutex.lock();

    if (this->srv_table.count(interface_name) == 0) {
        this->MB_mutex.unlock();
        return;
    }

    this->srv_table[interface_name]->close_connection(conn_id, true);

    this->MB_mutex.unlock();
}

}  // namespace server
}  // namespace rpc
}  // namespace vbs
