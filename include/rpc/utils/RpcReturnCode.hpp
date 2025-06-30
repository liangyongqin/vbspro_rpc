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

#ifndef INCLUDE_RPC_UTILS_RPCRETURNCODE_HPP_
#define INCLUDE_RPC_UTILS_RPCRETURNCODE_HPP_

#include <cstdint>

#include <elog/ExceptionCode.hpp>

namespace vbs {
namespace rpc {

/**
 * \brief This enumeration type defines the success of an operation and
 *        the possible errors that can occur during the operation.
 */
typedef enum ReturnMessage : int32_t {
    OK,
    RTPS_ERROR = -1027,
    TRANSPORT_ERROR,
    XML_ERROR,
    XML_INIT,
    CATCH_EXCEPTION,
    RECV_FAILED,
    UNIMPLEMENTED,
    DESERIALIZE_FAILED,
    SERIALIZE_FAILED,
    SERVER_NOT_RESPONDING,
    MESSAGE_ERROR,
    OUT_OF_RESOURCES,
    NOT_ENABLED,
    ALREADY_DELETED,
    ILLEGAL_OPERATION,
    INITIALIZE_ERROR,
    SERVER_NOT_FOUND,
    ALREADY_INUSE,
    SEND_FAILED,
    CLIENT_INTERNAL_ERROR,
    SERVER_INTERNAL_ERROR,
    OPERATION_NOT_FOUND,
    INTERFACE_NOT_FOUND,
    BAD_PARAMETER,
    CONNECTION_CLOSE,
    TIMEOUT,
    UNKNOWN
} ReturnMessage;

}  // namespace rpc
}  // namespace vbs

#endif  // INCLUDE_RPC_UTILS_RPCRETURNCODE_HPP_
