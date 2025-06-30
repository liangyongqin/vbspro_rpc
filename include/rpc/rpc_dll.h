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

#ifndef INCLUDE_RPC_RPC_DLL_H_
#define INCLUDE_RPC_RPC_DLL_H_

// #include "config.h"

// normalize macros
#if !defined(RPC_DYN_LINK) && !defined(RPC_STATIC_LINK) && !defined(EVBS_ALL_DYN_LINK) && !defined(EVBS_ALL_STATIC_LINK)
#define RPC_STATIC_LINK
#endif

#if defined(EVBS_ALL_DYN_LINK) && !defined(RPC_DYN_LINK)
#define RPC_DYN_LINK
#endif

#if defined(RPC_DYN_LINK) && defined(RPC_STATIC_LINK)
#error Must not define both RPC_DYN_LINK and RPC_STATIC_LINK
#endif

#if defined(EVBS_ALL_NO_LIB) && !defined(RPC_NO_LIB)
#define RPC_NO_LIB
#endif

// enable dynamic linking

#if defined(_WIN32)
#if defined(EVBS_ALL_DYN_LINK) || defined(RPC_DYN_LINK)
#if defined(RPC_SOURCE)
#define RPC_DllAPI __declspec(dllexport)
#else
#define RPC_DllAPI __declspec(dllimport)
#endif  // RPC_SOURCE
#else
#define RPC_DllAPI
#endif
#else
#define RPC_DllAPI
#endif  // _WIN32

// enabling user dynamic linking
#if defined(_WIN32) && defined(EVBS_USER_DLL_EXPORT)
#define RPCUSERDllExport __declspec(dllexport)
#else
#define RPCUSERDllExport
#endif

// Auto linking.

#if !defined(RPC_SOURCE) && !defined(EVBS_ALL_NO_LIB) && !defined(RPC_NO_LIB)

#if defined(EVBS_ALL_DYN_LINK) || defined(RPC_DYN_LINK)
#define EVBS_DYN_LINK
#endif

#include "vbsrpc_auto_link.h"
#endif  // auto-linking disabled

#endif  // INCLUDE_RPC_RPC_DLL_H_
