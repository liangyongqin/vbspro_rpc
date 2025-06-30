// Copyright 2016 Proyectos y Sistemas de Mantenimiento SL (eProsima).
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// #ifdef _WIN32
// // Remove linker warning LNK4221 on Visual Studio
// namespace {
// char dummy;
// }  // namespace
// #endif  // _WIN32

#include "RpcRtpsTransport.h"

#include <ecdr/Cdr.h>

#include <ecdr/exceptions/BadParamException.h>
using namespace vbsutil::ecdr::exception;
#include <utility>

::vbs::rpc::transport::RpcRtpsMessage::RpcRtpsMessage() {

    // m_message std::string
    m_message = "";
}

::vbs::rpc::transport::RpcRtpsMessage::~RpcRtpsMessage() {}

::vbs::rpc::transport::RpcRtpsMessage::RpcRtpsMessage(const RpcRtpsMessage& x) {
    (m_message) = x.m_message;
}

::vbs::rpc::transport::RpcRtpsMessage::RpcRtpsMessage(RpcRtpsMessage&& x) {
    (m_message) = std::move(x.m_message);
}

::vbs::rpc::transport::RpcRtpsMessage::RpcRtpsMessage(const std::string& message) {
    (m_message) = message;
}
::vbs::rpc::transport::RpcRtpsMessage& ::vbs::rpc::transport::RpcRtpsMessage::operator=(const RpcRtpsMessage & x) {

    if (this != &x) {
        (m_message) = x.m_message;
    }
    return *this;
}

::vbs::rpc::transport::RpcRtpsMessage& ::vbs::rpc::transport::RpcRtpsMessage::operator=(RpcRtpsMessage && x) {

    (m_message) = std::move(x.m_message);

    return *this;
}

bool ::vbs::rpc::transport::RpcRtpsMessage::operator==(const RpcRtpsMessage & x) const {
    return (this->message() == x.message());
}

bool ::vbs::rpc::transport::RpcRtpsMessage::operator!=(const RpcRtpsMessage & x) const {
    return !(*this == x);
}

void ::vbs::rpc::transport::RpcRtpsMessage::swap(::vbs::rpc::transport::RpcRtpsMessage& other_) {
    std::swap(m_message, other_.m_message);
}

size_t vbs::rpc::transport::RpcRtpsMessage::getMaxCdrSerializedSize(size_t current_alignment) {
    static_cast<void>(current_alignment);
    return _vbs_rpc_transport_RpcRtpsMessage_max_cdr_typesize;
}

size_t vbs::rpc::transport::RpcRtpsMessage::getCdrSerializedSize(const ::vbs::rpc::transport::RpcRtpsMessage& data,
                                                                 size_t current_alignment) {
    (void)data;
    size_t initial_alignment = current_alignment;

    current_alignment += 4 + vbsutil::ecdr::Cdr::alignment(current_alignment, 4) + data.message().size() + 1;
    return current_alignment - initial_alignment;
}

size_t vbs::rpc::transport::RpcRtpsMessage::getObjectDataSize() {
    return getMaxCdrSerializedSize();
}

void ::vbs::rpc::transport::RpcRtpsMessage::serialize(vbsutil::ecdr::Cdr& scdr) const {

    scdr << m_message;
}

void ::vbs::rpc::transport::RpcRtpsMessage::deserialize(vbsutil::ecdr::Cdr& dcdr) {

    dcdr >> m_message;
}

/*!
 * @brief This function sets a value in member message
 * @param _message const reference for member message
 */
void vbs::rpc::transport::RpcRtpsMessage::message(const std::string& _message) {
    (m_message) = _message;
}

/*!
 * @brief This function moves the value in member message
 * @param _message New value to be moved in member message
 */
void vbs::rpc::transport::RpcRtpsMessage::message(std::string&& _message) {
    (m_message) = std::move(_message);
}

/*!
 * @brief This function returns a reference to member message
 * @return Reference to member message
 */
std::string& vbs::rpc::transport::RpcRtpsMessage::message() {
    return (m_message);
}

/*!
 * @brief This function returns a constant reference to member message
 * @return Constant reference to member message
 */
const std::string& vbs::rpc::transport::RpcRtpsMessage::message() const {
    return (m_message);
}

size_t vbs::rpc::transport::RpcRtpsMessage::getKeyMaxCdrSerializedSize(size_t current_alignment) {
    size_t current_align = current_alignment;

    return current_align;
}
bool ::vbs::rpc::transport::RpcRtpsMessage::isKeyDefined() {
    return false;
}

void ::vbs::rpc::transport::RpcRtpsMessage::serializeKey(vbsutil::ecdr::Cdr& scdr) const {
    (void)scdr;
}

namespace vbs {
namespace rpc {
namespace transport {
std::ostream& operator<<(std::ostream& o, const ::vbs::rpc::transport::RpcRtpsMessage& sample) {

    o << "{\n";

    o << "message: " << sample.message() << "\n";

    o << "}\n";

    return o;
}
}  // namespace transport
}  // namespace rpc
}  // namespace vbs

std::string vbs::rpc::transport::RpcRtpsMessage::get_type_name() {
    return "vbs::rpc::transport::RpcRtpsMessage";
}

// std::string vbs::rpc::transport::RpcRtpsMessage::to_idl_string(std::set<std::string>* processedTypesPtr, const bool is_top) const {
//     if (!processedTypesPtr && is_top) {
//         processedTypesPtr = new std::set<std::string>();
//     }
//     if (processedTypesPtr && (processedTypesPtr->find("vbs::rpc::transport::RpcRtpsMessage") == processedTypesPtr->end())) {
//         processedTypesPtr->insert("vbs::rpc::transport::RpcRtpsMessage");
//     } else {
//         if (!is_top) {
//             return "";
//         }
//     }
//     std::ostringstream oss;

//     oss << "struct vbs::rpc::transport::RpcRtpsMessage {\n"

//                     "    string message;\n"
//         "};\n";

//     if (is_top) {
//         delete processedTypesPtr;
//     }
//     return oss.str();
// }
