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

#if defined(_MSC_VER)
#define EVBS_STRINGIZE(X) EVBS_DO_STRINGIZE(X)
#define EVBS_DO_STRINGIZE(X) #X

#if defined(_DEBUG)
#define EVBS_LIB_DEBUG_TAG "d"
#else
#define EVBS_LIB_DEBUG_TAG
#endif  // _DEBUG

// Select linkage option.
#if (defined(_DLL) || defined(_RTLDLL)) && defined(EVBS_DYN_LINK)
#define EVBS_LIB_PREFIX
#elif defined(EVBS_DYN_LINK)
#error "Mixing a dll EVBS library with a static runtime is a bad idea"
#else
#define EVBS_LIB_PREFIX "lib"
#endif

// Include library
#if defined(EVBS_RPC_LIB_NAME) && defined(EVBS_LIB_PREFIX) && defined(EVBS_LIB_DEBUG_TAG) && \
    defined(RPC_VERSION_MAJOR) && defined(RPC_VERSION_MINOR)
#pragma comment(lib, EVBS_LIB_PREFIX EVBS_STRINGIZE(EVBS_RPC_LIB_NAME) EVBS_LIB_DEBUG_TAG \
                "-" EVBS_STRINGIZE(RPC_VERSION_MAJOR) "." EVBS_STRINGIZE(RPC_VERSION_MINOR) ".lib")
#else
#error "Some required macros where not defined"
#endif

#endif  // _MSC_VER

// Undef macros
#ifdef EVBS_LIB_PREFIX
#undef EVBS_LIB_PREFIX
#endif

#ifdef EVBS_RPC_LIB_NAME
#undef EVBS_RPC_LIB_NAME
#endif

#ifdef EVBS_LIB_DEBUG_TAG
#undef EVBS_LIB_DEBUG_TAG
#endif
