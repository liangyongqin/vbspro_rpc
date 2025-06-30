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

#ifndef INCLUDE_RPC_UTILS_RPCDATATYPE_HPP_
#define INCLUDE_RPC_UTILS_RPCDATATYPE_HPP_

#include <ecdr/Cdr.h>
#include <sstream>

namespace vbs {
namespace rpc {

#define RPC_DOMAIN 7

class RpcHeader {
 public:
    RpcHeader();

    RpcHeader(uint32_t magic_num, int32_t msg_type, uint32_t sn, uint32_t body_len);

    ~RpcHeader();

    void serialize(vbsutil::ecdr::Cdr& cdr);

    void deserialize(vbsutil::ecdr::Cdr& cdr);

 public:
    uint32_t magic_num;
    int32_t msg_type;
    uint32_t sn;
    uint32_t body_len;
};

class RpcTrailer {
 public:
    RpcTrailer();

    RpcTrailer(int32_t status, uint32_t magic_num);

    ~RpcTrailer();

    void serialize(vbsutil::ecdr::Cdr& cdr);

 public:
    int32_t status;
    uint32_t magic_num;
};

class RpcMessageType {
 public:
    RpcMessageType();

    virtual ~RpcMessageType();

    virtual void serialize(vbsutil::ecdr::Cdr& cdr) const = 0;

    virtual void deserialize(vbsutil::ecdr::Cdr& cdr) = 0;

    virtual void reset_all_member();
};

} /* namespace rpc */
} /* namespace vbs */

#endif  // INCLUDE_RPC_UTILS_RPCDATATYPE_HPP_
