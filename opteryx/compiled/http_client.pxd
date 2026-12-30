from libcpp.string cimport string


cdef extern from "request_auth.hpp":
    cdef enum class AuthKind "RequestAuth::Kind":
        kNone
        kBearer
        kAwsKeys
    cdef cppclass CRequestAuth "RequestAuth":
        AuthKind kind
        string bearer
        string region
        string access_key
        string secret_key
        string session_token
        bint operator==(const CRequestAuth&)


cdef class RequestAuth:
    cdef CRequestAuth value
