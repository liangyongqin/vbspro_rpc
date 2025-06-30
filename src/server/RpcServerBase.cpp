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
#include <utils/Messages.h>
#include <utils/RpcReturnCode.hpp>
#include <utils/Utilities.h>
#include <server/RpcServerBase.h>
#include "ServerMB.h"
#include "RpcServerStruct.h"

namespace vbs {
namespace rpc {
namespace server {

RpcServerBase::RpcServerBase(ServerMB* MB, std::string interface_name, init_callback init_func,
                             deinit_callback deinit_func)
    : freezed(0),
      discovery_registered(0),
      cur_req_cnt(0),
      MB(MB),
      interface_name(interface_name),
      exception_func(nullptr),
      init_func(std::move(init_func)),
      deinit_func(std::move(deinit_func)) {
    if (this->MB->add_server(this) != ReturnMessage::OK) {
        throw std::exception();
    }

    RpcLogInfo(RPC_SERVER, "Server is running with interface : " << interface_name);
}

RpcServerBase::~RpcServerBase() {
    for (const auto& op : this->op_table) {
        delete op.second;
    }
}

void RpcServerBase::stop() {
    this->MB->remove_server(this);

    // no need to delete op_handler, it's done in destructor

    //close connection can not be called here since server is removed from srv_table
    //this->conn_set.size() == 0 : init is not called successfully or close connection is already called
    this->srv_mutex.lock();
    if (this->conn_set.size() != 0 && this->deinit_func != nullptr) {
        this->deinit_func();
    }
    this->srv_mutex.unlock();

    RpcLogInfo(RPC_SERVER, "Server is stopped : " << this->interface_name);
}

int32_t RpcServerBase::handle(vbsutil::ecdr::Cdr& body_dcdr, uint32_t conn_id, request_handler& req_handler,
                              std::string operation_name) {
    int32_t ret = 0;
    int32_t user_ret = ReturnMessage::OK;
    operation_handler* op_handler = nullptr;
    IDL_information* idl_info = nullptr;
    RpcMessageType* request = nullptr;
    RpcMessageType* response = nullptr;
    RequestMode req_mode;

    this->srv_mutex.lock();

    if (this->op_table.count(operation_name) == 0 || this->op_table[operation_name]->freezed == 1) {
        this->srv_mutex.unlock();
        RpcLogError(RPC_SERVER, ReturnMessage::OPERATION_NOT_FOUND,
                    "operation does not exist : " << this->interface_name << " " << operation_name);
        return ReturnMessage::OPERATION_NOT_FOUND;
    }

    op_handler = this->op_table[operation_name];

    if (conn_set.size() == 0 && this->init_func != nullptr) {
        try {
            ret = this->init_func();
        } catch (...) {  // LCOV_EXCL_START
            RpcLogError(RPC_SERVER, ReturnMessage::CATCH_EXCEPTION,
                        "catch exception from user init function" << this->interface_name);
        }  // LCOV_EXCL_STOP
        if (ret != ReturnMessage::OK) {
            this->srv_mutex.unlock();
            RpcLogError(RPC_SERVER, ret, "init function fail : " << this->interface_name);
            return ret;
        }
    }

    if (conn_set.count(conn_id) == 0) {  // only call insert is enough, count is used to enable log
        conn_set.insert(conn_id);
        RpcLogInfo(RPC_SERVER, "server insert new connection id : " << conn_id << " " << this->interface_name);
    }

    this->srv_mutex.unlock();

    idl_info = op_handler->IDL_info;

    if (idl_info->service_func == nullptr && idl_info->service_func_ret == nullptr && idl_info->service_cb == nullptr &&
        idl_info->service_cb_ret == nullptr) {
        RpcLogError(RPC_SERVER, ReturnMessage::OPERATION_NOT_FOUND,
                    "operation callback has not been registered : " << this->interface_name << " " << operation_name);
        return ReturnMessage::OPERATION_NOT_FOUND;
    }

    req_mode = req_handler.req_mode;

    op_handler->op_lock.lock();
    if (req_mode == RequestMode::ASYNC) {
        op_handler->conn_map[conn_id].emplace_back(req_handler);
    } else if (req_mode == RequestMode::EVENT) {
        ret = this->handle_event_register(op_handler, req_handler);
        if (ret != ReturnMessage::OK) {
            RpcLogError(RPC_SERVER, ret,
                        "handle event register fail : " << this->interface_name << " " << operation_name);
            op_handler->op_lock.unlock();
            return ret;
        }
        op_handler->event_map[conn_id] = std::move(req_handler);
    } else {
        // SYNC or FIRE_AND_FORGET
        if (op_handler->conn_map.count(conn_id) == 0) {
            op_handler->conn_map[conn_id];
        }
    }
    op_handler->op_lock.unlock();

    request = idl_info->request;
    response = idl_info->response;

    op_handler->idl_lock.lock();  //protect request/response

    try {
        if (request != nullptr) {
            request->deserialize(body_dcdr);
        }
    } catch (const std::exception& ex) {  // LCOV_EXCL_START
        op_handler->idl_lock.unlock();
        RpcLogError(RPC_SERVER, ReturnMessage::DESERIALIZE_FAILED,
                    "service deserialize request fail: " << ex.what() << " : " << this->interface_name);
        return ReturnMessage::DESERIALIZE_FAILED;
    }  // LCOV_EXCL_STOP

    // check trailer if needed, erase conn_map if invalid

    ServerContext context(conn_id, req_handler.req_id, req_mode);

    try {
        if (idl_info->service_func != nullptr) {
            idl_info->service_func(conn_id, req_mode, request, response);
        } else if (idl_info->service_cb != nullptr) {
            idl_info->service_cb(&context, request, response);
        } else if (idl_info->service_func_ret != nullptr) {
            user_ret = idl_info->service_func_ret(conn_id, req_mode, request, response);
        } else if (idl_info->service_cb_ret != nullptr) {
            user_ret = idl_info->service_cb_ret(&context, request, response);
        }
    } catch (...) {  // LCOV_EXCL_START
        op_handler->idl_lock.unlock();
        RpcLogError(RPC_SERVER, ReturnMessage::CATCH_EXCEPTION, "catch exception from user callback");
        return ReturnMessage::CATCH_EXCEPTION;
    }  // LCOV_EXCL_STOP

    // note: response is used in reply
    if (req_mode == RequestMode::SYNC) {
        ret = this->reply(conn_id, op_handler, req_handler, response, 1, user_ret);
        if (ret != ReturnMessage::OK) {
            op_handler->idl_lock.unlock();
            return ret;
        }
    }

    op_handler->idl_lock.unlock();

    return ReturnMessage::OK;
}

int32_t RpcServerBase::reply(uint32_t conn_id, operation_handler* op_handler, request_handler& req_handler,
                             RpcMessageType* response, int8_t endflag, int32_t ret_val) {
    int32_t ret = 0;

    vbsutil::ecdr::FastBuffer cdrBuffer;
    vbsutil::ecdr::Cdr scdr(cdrBuffer);

    scdr.jump(MSG_HEADER_SIZE);

    try {
        scdr.serialize(this->interface_name);
        scdr.serialize(op_handler->operation_name);
    } catch (const std::exception& ex) {  // LCOV_EXCL_START
        RpcLogError(RPC_SERVER, ReturnMessage::SERIALIZE_FAILED,
                    "service serialize names fail" << ex.what() << " : " << this->interface_name);
        return ReturnMessage::SERIALIZE_FAILED;
    }  // LCOV_EXCL_STOP

    try {
        if (response != nullptr) {
            response->serialize(scdr);
        }
    } catch (const std::exception& ex) {  // LCOV_EXCL_START
        RpcLogError(RPC_SERVER, ReturnMessage::SERIALIZE_FAILED,
                    "service serialize response fail: " << ex.what() << " : " << this->interface_name);
        if (response != nullptr && req_handler.req_mode == RequestMode::SYNC) {
            response->reset_all_member();
        }
        return ReturnMessage::SERIALIZE_FAILED;
    }  // LCOV_EXCL_STOP

    if (response != nullptr && req_handler.req_mode == RequestMode::SYNC) {
        response->reset_all_member();
    }

    ret = this->MB->service_exit(scdr, req_handler, ret_val, endflag, 0);
    if (ret != ReturnMessage::OK) {
        return ret;
    }

    if (endflag == 1 && req_handler.req_mode == RequestMode::ASYNC) {
        op_handler->op_lock.lock();
        if (op_handler->conn_map.count(conn_id) != 0) {
            for (auto it = op_handler->conn_map[conn_id].begin(); it != op_handler->conn_map[conn_id].end(); ++it) {
                if (it->req_id == req_handler.req_id) {
                    op_handler->conn_map[conn_id].erase(it);
                    break;
                }
            }
        }
        op_handler->op_lock.unlock();
    }

    return ReturnMessage::OK;
}

int32_t RpcServerBase::publish_event(uint32_t conn_id, operation_handler* op_handler, RpcMessageType* event,
                                     bool is_unicast) {
    int32_t ret = 0;
    uint32_t event_length = 0;

    vbsutil::ecdr::FastBuffer cdrBuffer;
    vbsutil::ecdr::Cdr scdr(cdrBuffer);

    scdr.jump(MSG_HEADER_SIZE);

    try {
        scdr.serialize(this->interface_name);
        scdr.serialize(op_handler->operation_name);
    } catch (const std::exception& ex) {  // LCOV_EXCL_START
        RpcLogError(RPC_SERVER, ReturnMessage::SERIALIZE_FAILED,
                    "event serialize names fail: " << ex.what() << " : " << this->interface_name);
        return ReturnMessage::SERIALIZE_FAILED;
    }  // LCOV_EXCL_STOP

    try {
        if (event != nullptr) {
            event->serialize(scdr);
        }
    } catch (const std::exception& ex) {  // LCOV_EXCL_START
        RpcLogError(RPC_SERVER, ReturnMessage::SERIALIZE_FAILED,
                    "event serialize event fail: " << ex.what() << " : " << this->interface_name);
        return ReturnMessage::SERIALIZE_FAILED;
    }  // LCOV_EXCL_STOP

    event_length = scdr.getSerializedDataLength() - MSG_HEADER_SIZE;

    op_handler->op_lock.lock();
    if (is_unicast) {
        ret = this->MB->event_exit(scdr, op_handler->event_map[conn_id], event_length);
        if (ret != ReturnMessage::OK) {
            RpcLogError(RPC_SERVER, ret, "send one event fail : " << op_handler->operation_name);
        }
    } else {
        for (auto& event_ins : op_handler->event_map) {
            ret = this->MB->event_exit(scdr, event_ins.second, event_length);
            if (ret != ReturnMessage::OK) {
                RpcLogError(RPC_SERVER, ret, "send one event fail : " << op_handler->operation_name);
            }
        }
        op_handler->history_list.push_event(std::move(cdrBuffer), event_length);
    }
    op_handler->op_lock.unlock();

    return ReturnMessage::OK;
}

int32_t RpcServerBase::handle_event_register(operation_handler* op_handler, request_handler& req_handler) {
    int32_t ret = 0;

    vbsutil::ecdr::FastBuffer cdrBuffer;
    vbsutil::ecdr::Cdr scdr(cdrBuffer);

    scdr.jump(MSG_HEADER_SIZE);

    try {
        scdr.serialize(this->interface_name);
        scdr.serialize(op_handler->operation_name);
    } catch (const std::exception& ex) {  // LCOV_EXCL_START
        RpcLogError(RPC_SERVER, ReturnMessage::SERIALIZE_FAILED,
                    "event serialize names fail: " << ex.what() << " : " << this->interface_name);
        return ReturnMessage::SERIALIZE_FAILED;
    }  // LCOV_EXCL_STOP

    ret = this->MB->service_exit(scdr, req_handler, 0, 1, 0);
    if (ret != ReturnMessage::OK) {
        RpcLogInfo(RPC_SERVER, "send event ack fail: " << op_handler->operation_name);
        return ret;
    }

    //when this interface is called, it is already in critical section of op_mutex
    for (struct history_handler& his_handler : op_handler->history_list.event_list) {
        vbsutil::ecdr::Cdr history_cdr(his_handler.fastbuf);

        history_cdr.jump(MSG_HEADER_SIZE + his_handler.event_length);

        ret = this->MB->event_exit(history_cdr, req_handler, his_handler.event_length);
        if (ret != ReturnMessage::OK) {
            RpcLogInfo(RPC_SERVER, "send hisory event fail: " << op_handler->operation_name);
        }
    }

    return ReturnMessage::OK;
}

void RpcServerBase::close_connection(uint32_t conn_id, bool gracefully_close) {
    operation_handler* op_handler = nullptr;

    if (!gracefully_close && this->exception_func != nullptr) {
        try {
            this->exception_func(ReturnMessage::CONNECTION_CLOSE, conn_id);
        } catch (...) {  // LCOV_EXCL_START
            RpcLogError(RPC_SERVER, ReturnMessage::CATCH_EXCEPTION, "catch exception from exception function");
        }  // LCOV_EXCL_STOP
    }

    this->srv_mutex.lock();

    if (conn_set.count(conn_id) == 0) {
        this->srv_mutex.unlock();
        RpcLogInfo(RPC_SERVER, "this connection is not opened: " << conn_id << " " << this->interface_name);
        return;
    }

    for (const auto& op_ins : this->op_table) {
        op_handler = op_ins.second;

        op_handler->op_lock.lock();
        if (op_handler->conn_map.count(conn_id) == 0 && op_handler->event_map.count(conn_id) == 0) {
            op_handler->op_lock.unlock();
            continue;
        }

        op_handler->conn_map.erase(conn_id);
        op_handler->event_map.erase(conn_id);

        op_handler->op_lock.unlock();
    }

    conn_set.erase(conn_id);

    RpcLogInfo(RPC_SERVER, "server erase connection id : " << conn_id << " " << this->interface_name);

    if (conn_set.size() == 0 && this->deinit_func != nullptr) {
        try {
            this->deinit_func();
        } catch (...) {  // LCOV_EXCL_START
            RpcLogError(RPC_SERVER, ReturnMessage::CATCH_EXCEPTION, "catch exception from deinit function");
        }  // LCOV_EXCL_STOP
    }

    this->srv_mutex.unlock();
}

void RpcServerBase::suspend() {
    if (this->MB->srv_table.count(this->interface_name) == 0) {
        return;
    }

    if (this->freezed == 1) {
        return;
    }

    this->freezed = 1;

    RpcLogInfo(RPC_SERVER, "Server suspend : " << this->interface_name);
}

void RpcServerBase::restart() {
    if (this->MB->srv_table.count(this->interface_name) != 0) {
        return;
    }

    if (this->freezed == 0) {
        return;
    }

    this->freezed = 0;

    RpcLogInfo(RPC_SERVER, "Server restart : " << this->interface_name);
}

int32_t RpcServerBase::suspend_operation(std::string operation_name) {
    operation_handler* op_handler = nullptr;

    if (this->op_table.count(operation_name) == 0) {
        RpcLogError(RPC_SERVER, ReturnMessage::ILLEGAL_OPERATION,
                    "no such operation : " << this->interface_name << " " << operation_name);
        return ReturnMessage::ILLEGAL_OPERATION;
    }

    op_handler = this->op_table[operation_name];

    op_handler->op_lock.lock();
    op_handler->freezed = 1;
    op_handler->op_lock.unlock();

    return ReturnMessage::OK;
}

int32_t RpcServerBase::restart_operation(std::string operation_name) {
    operation_handler* op_handler = nullptr;

    if (this->op_table.count(operation_name) == 0) {
        RpcLogError(RPC_SERVER, ReturnMessage::ILLEGAL_OPERATION,
                    "no such operation : " << this->interface_name << " " << operation_name);
        return ReturnMessage::ILLEGAL_OPERATION;
    }

    op_handler = this->op_table[operation_name];

    op_handler->op_lock.lock();
    op_handler->freezed = 0;
    op_handler->op_lock.unlock();

    return ReturnMessage::OK;
}

std::string RpcServerBase::get_interface_name() {
    return this->interface_name;
}

}  // namespace server
}  // namespace rpc
}  // namespace vbs
