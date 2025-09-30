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
#include <server/RpcServer.h>
#include "ServerMB.h"
#include "RpcServerStruct.h"

namespace vbs {
namespace rpc {

RpcServer::RpcServer(server::ServerMB* MB, std::string profile_name, std::string interface_name, uint32_t event_depth,
                     server::init_callback init_func, server::deinit_callback deinit_func)
    : RpcServerBase(MB, std::move(interface_name), std::move(init_func), std::move(deinit_func)),
      event_depth(event_depth),
      profile_name(std::move(profile_name)),
      version(ServerVersion::NORMAL) {}

RpcServer::RpcServer(server::ServerMB* MB, RpcMessageType* request, RpcMessageType* response,
                     std::string interface_name)
    : RpcServerBase(MB, std::move(interface_name)), event_depth(0), profile_name(""), version(ServerVersion::AD) {
    this->op_table["operation"] =
        new server::operation_handler("operation", new server::IDL_information(request, response), event_depth);
}

RpcServer::~RpcServer() {
    //op_handler is deleted in server base
    //AD should delete IDL_info by RPC_Server
    if (version == ServerVersion::AD) {
        if (this->op_table.count("operation") != 0) {
            delete this->op_table["operation"]->IDL_info;
        }
    }
}

int32_t RpcServer::register_impl(server::RpcServerImpl* impl) {
    if (impl == nullptr) {
        RpcLogError(RPC_SERVER, ReturnMessage::BAD_PARAMETER, "invalid RpcServerImpl : " << this->interface_name);
        return ReturnMessage::BAD_PARAMETER;
    }

    if (this->profile_name != impl->profile_name) {
        RpcLogError(RPC_SERVER, ReturnMessage::BAD_PARAMETER,
                    "wrong profile name: " << this->profile_name << " and " << impl->profile_name << " : "
                                           << this->interface_name);
        return ReturnMessage::BAD_PARAMETER;
    }

    if (impl->srv != nullptr) {
        RpcLogError(RPC_SERVER, ReturnMessage::ALREADY_INUSE, "this impl is using now : " << this->interface_name);
        return ReturnMessage::ALREADY_INUSE;
    }

    impl->srv = this;

    this->exception_func = impl->exception_func;

    this->srv_mutex.lock();

    for (const auto& idl_ins : impl->IDL_table) {
        if (this->op_table.count(idl_ins.first) != 0) {
            this->srv_mutex.unlock();
            RpcLogError(RPC_SERVER, ReturnMessage::ALREADY_INUSE,
                        "this server is already registered : " << this->interface_name);
            return ReturnMessage::ALREADY_INUSE;
        }
        this->op_table[idl_ins.first] = new server::operation_handler(idl_ins.first, idl_ins.second, event_depth);
    }

    this->srv_mutex.unlock();

    RpcLogInfo(RPC_SERVER, "server register impl success with interface: " << this->interface_name);

    return ReturnMessage::OK;
}

int32_t RpcServer::set_callback_void(server::service_callback func) {
    server::IDL_information* idl_info = nullptr;

    if (func == nullptr) {
        RpcLogError(RPC_SERVER, ReturnMessage::BAD_PARAMETER, "invalid service function : " << this->interface_name);
        return ReturnMessage::BAD_PARAMETER;
    }

    idl_info = this->op_table["operation"]->IDL_info;

    if (idl_info->service_func != nullptr || idl_info->service_func_ret != nullptr) {
        RpcLogError(RPC_SERVER, ReturnMessage::ALREADY_INUSE,
                    "this server is already registered : " << this->interface_name);
        return ReturnMessage::ALREADY_INUSE;
    }

    idl_info->service_func = std::move(func);

    RpcLogInfo(RPC_SERVER, "server register callback success : " << this->interface_name);

    return ReturnMessage::OK;
}

int32_t RpcServer::set_callback_ret(server::service_callback_ret func) {
    server::IDL_information* idl_info = nullptr;

    if (func == nullptr) {
        RpcLogError(RPC_SERVER, ReturnMessage::BAD_PARAMETER, "invalid service function : " << this->interface_name);
        return ReturnMessage::BAD_PARAMETER;
    }

    idl_info = this->op_table["operation"]->IDL_info;

    if (idl_info->service_func != nullptr || idl_info->service_func_ret != nullptr) {
        RpcLogError(RPC_SERVER, ReturnMessage::ALREADY_INUSE,
                    "this server is already registered : " << this->interface_name);
        return ReturnMessage::ALREADY_INUSE;
    }

    idl_info->service_func_ret = std::move(func);

    RpcLogInfo(RPC_SERVER, "server register callback success : " << this->interface_name);

    return ReturnMessage::OK;
}

int32_t RpcServer::unregister_impl(server::RpcServerImpl* impl) {
    if (impl == nullptr || impl->srv != this) {
        RpcLogError(RPC_SERVER, ReturnMessage::BAD_PARAMETER, "invalid RpcServerImpl");
        return ReturnMessage::BAD_PARAMETER;
    }

    if (this->profile_name != impl->profile_name) {
        RpcLogError(RPC_SERVER, ReturnMessage::BAD_PARAMETER,
                    "wrong profile name : " << this->profile_name << " " << impl->profile_name << " : "
                                            << this->interface_name);
        return ReturnMessage::BAD_PARAMETER;
    }

    {
        std::unique_lock<std::mutex> lk(this->MB->MB_mutex);
        while (this->cur_req_cnt != 0) {
            this->MB->MB_cv.wait(lk);
        }
        this->srv_mutex.lock();
        for (auto& idl_ins : impl->IDL_table) {
            // idl_ins.first is the operation name
            if (this->op_table.count(idl_ins.first) != 0) {
                delete this->op_table[idl_ins.first];
                this->op_table.erase(idl_ins.first);
            }
        }
        this->srv_mutex.unlock();
    }

    impl->srv = nullptr;

    this->exception_func = nullptr;

    RpcLogInfo(RPC_SERVER, "server unregister success : " << this->interface_name);

    return ReturnMessage::OK;
}

int32_t RpcServer::unregister_impl() {
    this->op_table["operation"]->IDL_info->service_func = nullptr;
    this->op_table["operation"]->IDL_info->service_func_ret = nullptr;

    RpcLogInfo(RPC_SERVER, "server unrigister success: " << this->interface_name);

    return ReturnMessage::OK;
}

int32_t RpcServer::send_async_internal(uint32_t conn_id, uint32_t req_id, std::string operation_name,
                                       RpcMessageType* response, bool with_ret, int32_t ret_val,
                                       StreamStatus end_flag) {
    int32_t ret = 0;
    server::operation_handler* op_handler = nullptr;
    server::IDL_information* idl_info = nullptr;
    server::request_handler req_handler;

    if (this->op_table.count(operation_name) == 0 || this->op_table[operation_name]->freezed == 1) {
        RpcLogErrorKeyT(RPC_SERVER, ReturnMessage::OPERATION_NOT_FOUND, "RPC_SERVER_SEND",
                        "send fail, operation name is invalid : " << this->interface_name << " " << operation_name);
        return ReturnMessage::OPERATION_NOT_FOUND;
    }

    op_handler = this->op_table[operation_name];

    idl_info = op_handler->IDL_info;

    if (with_ret && (idl_info->service_func_ret == nullptr && idl_info->service_cb_ret == nullptr)) {
        RpcLogErrorKeyT(
            RPC_SERVER, ReturnMessage::ILLEGAL_OPERATION, "RPC_SERVER_SEND",
            "send fail, this operation does not need return value : " << this->interface_name << " " << operation_name);
        return ReturnMessage::ILLEGAL_OPERATION;
    }

    if (!with_ret && (idl_info->service_func == nullptr && idl_info->service_cb == nullptr)) {
        RpcLogErrorKeyT(
            RPC_SERVER, ReturnMessage::ILLEGAL_OPERATION, "RPC_SERVER_SEND",
            "send fail, this operation needs return value : " << this->interface_name << " " << operation_name);
        return ReturnMessage::ILLEGAL_OPERATION;
    }

    if (response == nullptr && idl_info->response != nullptr) {
        RpcLogErrorKeyT(
            RPC_SERVER, ReturnMessage::BAD_PARAMETER, "RPC_SERVER_SEND",
            "send fail, this operation need response value : " << this->interface_name << " " << operation_name);
        return ReturnMessage::BAD_PARAMETER;
    }

    if (response != nullptr && idl_info->response == nullptr) {
        RpcLogErrorKeyT(
            RPC_SERVER, ReturnMessage::BAD_PARAMETER, "RPC_SERVER_SEND",
            "send fail, this operation do not need response value : " << this->interface_name << " " << operation_name);
        return ReturnMessage::BAD_PARAMETER;
    }

    op_handler->op_lock.lock();

    if (op_handler->conn_map.count(conn_id) == 0) {
        op_handler->op_lock.unlock();
        RpcLogErrorKeyT(
            RPC_SERVER, ReturnMessage::ILLEGAL_OPERATION, "RPC_SERVER_SEND",
            "send fail, invalid connection id : " << this->interface_name << " " << operation_name << " " << conn_id);
        return ReturnMessage::ILLEGAL_OPERATION;
    }

    if (op_handler->conn_map[conn_id].size() == 0) {
        op_handler->op_lock.unlock();
        RpcLogErrorKeyT(
            RPC_SERVER, ReturnMessage::ILLEGAL_OPERATION, "RPC_SERVER_SEND",
            "send fail, have not recv async request yet : " << this->interface_name << " " << operation_name);
        return ReturnMessage::ILLEGAL_OPERATION;
    }

    if (req_id == 0) {
        req_handler = op_handler->conn_map[conn_id].front();
    } else {
        for (const auto& handler : op_handler->conn_map[conn_id]) {
            if (handler.req_id == req_id) {
                req_handler = handler;
                break;
            }
        }
    }

    if (req_handler.req_id == 0) {
        op_handler->op_lock.unlock();
        RpcLogErrorKeyT(RPC_SERVER, ReturnMessage::ILLEGAL_OPERATION, "RPC_SERVER_SEND",
                        "send fail, invalid request id: " << this->interface_name << " " << operation_name);
        return ReturnMessage::ILLEGAL_OPERATION;
    }

    if (req_handler.req_mode == RequestMode::SYNC) {
        op_handler->op_lock.unlock();
        RpcLogErrorKeyT(RPC_SERVER, ReturnMessage::ILLEGAL_OPERATION, "RPC_SERVER_SEND",
                        "send fail, this is a sync request : " << this->interface_name << " " << operation_name);
        return ReturnMessage::ILLEGAL_OPERATION;
    }

    op_handler->op_lock.unlock();

    ret = this->reply(conn_id, op_handler, req_handler, response, static_cast<int8_t>(end_flag), ret_val);
    if (ret != ReturnMessage::OK) {
        return ret;
    }

    return ReturnMessage::OK;
}

int32_t RpcServer::send_async(uint32_t conn_id, uint32_t req_id, std::string operation_name, RpcMessageType* response,
                              int32_t ret_val, StreamStatus end_flag) {
    return this->send_async_internal(conn_id, req_id, std::move(operation_name), response, true, ret_val, end_flag);
}

int32_t RpcServer::send_async(uint32_t conn_id, std::string operation_name, RpcMessageType* response, int32_t ret_val,
                              StreamStatus end_flag) {
    return this->send_async_internal(conn_id, 0, std::move(operation_name), response, true, ret_val, end_flag);
}

int32_t RpcServer::send_async(uint32_t conn_id, uint32_t req_id, std::string operation_name, RpcMessageType* response,
                              StreamStatus end_flag) {
    return this->send_async_internal(conn_id, req_id, std::move(operation_name), response, false, 0, end_flag);
}

int32_t RpcServer::send_async(uint32_t conn_id, std::string operation_name, RpcMessageType* response,
                              StreamStatus end_flag) {
    return this->send_async_internal(conn_id, 0, std::move(operation_name), response, false, 0, end_flag);
}

int32_t RpcServer::send_async(uint32_t conn_id, uint32_t req_id, std::string operation_name, int32_t ret_val,
                              StreamStatus end_flag) {
    return this->send_async_internal(conn_id, req_id, std::move(operation_name), nullptr, true, ret_val, end_flag);
}

int32_t RpcServer::send_async(uint32_t conn_id, std::string operation_name, int32_t ret_val, StreamStatus end_flag) {
    return this->send_async_internal(conn_id, 0, std::move(operation_name), nullptr, true, ret_val, end_flag);
}

int32_t RpcServer::send_async(uint32_t conn_id, uint32_t req_id, std::string operation_name, StreamStatus end_flag) {
    return this->send_async_internal(conn_id, req_id, std::move(operation_name), nullptr, false, 0, end_flag);
}

int32_t RpcServer::send_async(uint32_t conn_id, std::string operation_name, StreamStatus end_flag) {
    return this->send_async_internal(conn_id, 0, std::move(operation_name), nullptr, false, 0, end_flag);
}

//AD version
int32_t RpcServer::send_async(uint32_t conn_id, RpcMessageType* response, int32_t ret_val, StreamStatus end_flag) {
    return this->send_async_internal(conn_id, 0, "operation", response, true, ret_val, end_flag);
}

//AD version
int32_t RpcServer::send_async(uint32_t conn_id, RpcMessageType* response, StreamStatus end_flag) {
    return this->send_async_internal(conn_id, 0, "operation", response, false, 0, end_flag);
}

int32_t RpcServer::send_event_internal(uint32_t conn_id, std::string operation_name, RpcMessageType* event,
                                       bool is_unicast) {
    int32_t ret = 0;
    server::operation_handler* op_handler = nullptr;

    if (this->op_table.count(operation_name) == 0 || this->op_table[operation_name]->freezed == 1) {
        RpcLogError(RPC_SERVER, ReturnMessage::OPERATION_NOT_FOUND,
                    "send event fail, operation name is invalid : " << this->interface_name << " " << operation_name);
        return ReturnMessage::OPERATION_NOT_FOUND;
    }

    op_handler = this->op_table[operation_name];

    if (event == nullptr && op_handler->IDL_info->response != nullptr) {
        RpcLogError(
            RPC_SERVER, ReturnMessage::BAD_PARAMETER,
            "send event fail, this event need message value : " << this->interface_name << " " << operation_name);
        return ReturnMessage::BAD_PARAMETER;
    }

    if (event != nullptr && op_handler->IDL_info->response == nullptr) {
        RpcLogError(RPC_SERVER, ReturnMessage::BAD_PARAMETER,
                    "send event fail, this event do not need message value : " << this->interface_name << " "
                                                                               << operation_name);
        return ReturnMessage::BAD_PARAMETER;
    }

    if (is_unicast) {
        op_handler->op_lock.lock();
        if (op_handler->event_map.count(conn_id) == 0) {
            op_handler->op_lock.unlock();
            RpcLogError(RPC_SERVER, ReturnMessage::ILLEGAL_OPERATION,
                        "send event fail, invalid connection id : " << this->interface_name << " " << operation_name
                                                                    << " " << conn_id);
            return ReturnMessage::ILLEGAL_OPERATION;
        }
        op_handler->op_lock.unlock();
    }

    ret = this->publish_event(conn_id, op_handler, event, is_unicast);
    if (ret != ReturnMessage::OK) {
        return ret;
    }

    return ReturnMessage::OK;
}

int32_t RpcServer::send_event(uint32_t conn_id, std::string operation_name, RpcMessageType* event) {
    return send_event_internal(conn_id, std::move(operation_name), event, true);
}

int32_t RpcServer::send_event(std::string operation_name, RpcMessageType* event) {
    return send_event_internal(0, std::move(operation_name), event, false);
}

}  // namespace rpc
}  // namespace vbs
