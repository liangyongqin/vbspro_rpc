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

#ifndef _EDDS_GENERATED_798340763_VBS_RPC_TRANSPORT_RPCRTPSTRANSPORT_H_
#define _EDDS_GENERATED_798340763_VBS_RPC_TRANSPORT_RPCRTPSTRANSPORT_H_

//

// #include "SafeEnum.h"
// #include "ContainerPrintHelpers.h"

#include <ertps/utils/fixed_size_string.hpp>

#include <stdint.h>
#include <array>
#include <string>
#include <vector>
#include <map>
#include <bitset>
#include <iostream>

#include <type_traits>
#include <set>

#if defined(_WIN32)
#if defined(VBS_USER_DLL_EXPORT)
#define vbs_user_DllExport __declspec(dllexport)
#else
#define vbs_user_DllExport
#endif  // VBS_USER_DLL_EXPORT
#else
#define vbs_user_DllExport
#endif  // _WIN32

#if defined(_WIN32)
#if defined(VBS_USER_DLL_EXPORT)
#if defined(RpcRtpsTransport_SOURCE)
#define RpcRtpsTransport_DllAPI __declspec(dllexport)
#else
#define RpcRtpsTransport_DllAPI __declspec(dllimport)
#endif  // RpcRtpsTransport_SOURCE
#else
#define RpcRtpsTransport_DllAPI
#endif  // VBS_USER_DLL_EXPORT
#else
#define RpcRtpsTransport_DllAPI
#endif  // _WIN32

namespace vbsutil {
namespace ecdr {
class Cdr;
}  // namespace ecdr
}  // namespace vbsutil

namespace vbs {}
constexpr int64_t _vbs_rpc_transport_RpcRtpsMessage_max_cdr_typesize {264ULL};
constexpr int64_t _vbs_rpc_transport_RpcRtpsMessage_max_key_cdr_typesize {0ULL};

namespace vbs {

namespace rpc {

namespace transport {

/*!
 * @brief This class represents the structure RpcRtpsMessage defined by the user in the IDL file.
 * @ingroup RPCRTPSTRANSPORT
 */

class RpcRtpsMessage {
 public:
    /*!
     * @brief Default constructor.
     */
    vbs_user_DllExport RpcRtpsMessage();

    /*!
     * @brief Default destructor.
     */
    vbs_user_DllExport ~RpcRtpsMessage();

    /*!
     * @brief Copy constructor.
     * @param x Reference to the object ::vbs::rpc::transport::RpcRtpsMessage that will be copied.
     */
    vbs_user_DllExport RpcRtpsMessage(const RpcRtpsMessage& x);

    /*!
     * @brief Move constructor.
     * @param x Reference to the object ::vbs::rpc::transport::RpcRtpsMessage that will be copied.
     */
    vbs_user_DllExport RpcRtpsMessage(RpcRtpsMessage&& x);

    /*!
     * @brief Move constructor.
     * @param x All parameters to the object ::vbs::rpc::transport::RpcRtpsMessage that will be copied.
     */
    vbs_user_DllExport RpcRtpsMessage(const std::string& message);
    /*!
     * @brief Copy assignment.
     * @param x Reference to the object ::vbs::rpc::transport::RpcRtpsMessage that will be copied.
     */
    vbs_user_DllExport RpcRtpsMessage& operator=(const RpcRtpsMessage& x);

    /*!
     * @brief Move assignment.
     * @param x Reference to the object ::vbs::rpc::transport::RpcRtpsMessage that will be copied.
     */
    vbs_user_DllExport RpcRtpsMessage& operator=(RpcRtpsMessage&& x);

    /*!
     * @brief Comparison operator.
     * @param x ::vbs::rpc::transport::RpcRtpsMessage object to compare.
     */
    vbs_user_DllExport bool operator==(const RpcRtpsMessage& x) const;

    /*!
     * @brief Comparison operator.
     * @param x ::vbs::rpc::transport::RpcRtpsMessage object to compare.
     */
    vbs_user_DllExport bool operator!=(const RpcRtpsMessage& x) const;

    /*!
     * @brief This function returns a const reference to member message
     * @param _message New value to be copied in member message
     */
    vbs_user_DllExport void message(const std::string& _message);
    /*!
     * @brief This function moves the value in member message
     * @param _message New value to be moved in member message
     */
    vbs_user_DllExport void message(std::string&& _message);

    /*!
     * @brief This function returns a reference to member message
     * @return Reference to member message
     */
    vbs_user_DllExport std::string& message();

    /*!
     * @brief This function returns a constant reference to member message
     * @return Constant reference to member message
     */
    vbs_user_DllExport const std::string& message() const;

    /*!
     * @brief This function returns the maximum serialized size of an object
     * depending on the buffer alignment.
     * @param current_alignment Buffer alignment.
     * @return Maximum serialized size.
     */
    vbs_user_DllExport static size_t getMaxCdrSerializedSize(size_t current_alignment = 0);

    /*!
     * @brief This function returns the serialized size of a data depending on the buffer alignment.
     * @param data Data which is calculated its serialized size.
     * @param current_alignment Buffer alignment.
     * @return Serialized size.
     */
    vbs_user_DllExport static size_t getCdrSerializedSize(const ::vbs::rpc::transport::RpcRtpsMessage& data,
                                                          size_t current_alignment = 0);

    /*!
     * @brief This function returns the size of an object.
     * @param current_alignment Buffer alignment.
     * @return Maximum serialized size.
     */
    vbs_user_DllExport static size_t getObjectDataSize();

    /*!
     * @brief This function serializes an object using CDR serialization.
     * @param cdr CDR serialization object.
     */
    vbs_user_DllExport void serialize(vbsutil::ecdr::Cdr& cdr) const;

    /*!
     * @brief This function deserializes an object using CDR serialization.
     * @param cdr CDR serialization object.
     */
    vbs_user_DllExport void deserialize(vbsutil::ecdr::Cdr& cdr);

    /*!
     * @brief This function returns the maximum serialized size of the Key of an object
     * depending on the buffer alignment.
     * @param current_alignment Buffer alignment.
     * @return Maximum serialized size.
     */
    vbs_user_DllExport static size_t getKeyMaxCdrSerializedSize(size_t current_alignment = 0);
    /*!
     * @brief This function tells you if the Key has been defined for this type
     */
    vbs_user_DllExport static bool isKeyDefined();

    /*!
     * @brief This function serializes the key members of an object using CDR serialization.
     * @param cdr CDR serialization object.
     */
    vbs_user_DllExport void serializeKey(vbsutil::ecdr::Cdr& cdr) const;
    void swap(::vbs::rpc::transport::RpcRtpsMessage& other_);

    //     std::string to_idl_string(std::set<std::string>* processedTypes = nullptr, const bool is_top = true) const;

    static std::string get_type_name();

    friend vbs_user_DllExport std::ostream& operator<<(std::ostream& o,
                                                       const ::vbs::rpc::transport::RpcRtpsMessage& sample);

    void VBSVersionPrinter() { std::cout << "VBS IDL Gen Version 1.3.0-20240522-001" << std::endl; }

    void VBSDdsPrinter() { std::cout << "This is Dds code." << std::endl; }

 private:
    std::string m_message;
};

inline void swap(::vbs::rpc::transport::RpcRtpsMessage& a, ::vbs::rpc::transport::RpcRtpsMessage& b) {
    a.swap(b);
}

}  // namespace transport

}  // namespace rpc

}  // namespace vbs

#endif  // _EDDS_GENERATED_798340763_VBS_RPC_TRANSPORT_RPCRTPSTRANSPORT_H_
