#include <cstdio>
#include <cstdint>
#include <exception>
#include <fstream>
#include <optional>
#include <string>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>
#include <vector>

#include <boost/asio/co_spawn.hpp>
#include <boost/asio/io_context.hpp>
#include <google/protobuf/wrappers.pb.h>
#include <gtest/gtest.h>

#include "rpcpio/channel.h"
#include "rpcpio/client_context.h"
#include "rpcpio/server.h"
#include "rpcpio/server_context.h"
#include "rpcpio/status.h"
#include "rpcpio/streaming_method.h"
#include "rpcpio/unary_method.h"

static_assert(noexcept(
    std::declval<rpcpio::Server&>().StartUnix(std::declval<std::string>())));

namespace {

using StringValue = google::protobuf::StringValue;

constexpr rpcpio::UnaryMethod<StringValue, StringValue> kEcho{
    "/test.UnixSocket/Echo"};
constexpr rpcpio::ServerStreamingMethod<StringValue, StringValue> kStream{
    "/test.UnixSocket/Stream"};

std::string MakeSocketPath(const char* tag) {
    return "/tmp/rpcpio_" + std::string(tag) + "_" +
           std::to_string(::getpid()) + ".sock";
}

rpcpio::ChannelOptions H2cOptions() {
    rpcpio::ChannelOptions opts;
    opts.use_tls = false;
    opts.use_h2c = true;
    return opts;
}

}  // namespace

TEST(UnixSocketRpc, UnaryAndServerStreamingRoundTripAndCleanupSocket) {
    const std::string sock_path = MakeSocketPath("rt");
    ::unlink(sock_path.c_str());

    boost::asio::io_context server_ioc;
    rpcpio::ServerOptions server_opts;
    server_opts.use_h2c = true;
    server_opts.num_threads = 1;
    rpcpio::Server server(server_ioc, server_opts);

    server.RegisterUnary(
        kEcho,
        [](rpcpio::ServerContext&, const StringValue& req)
            -> boost::asio::awaitable<rpcpio::StatusOr<StringValue>> {
            StringValue resp;
            resp.set_value("echo:" + req.value());
            co_return resp;
        });

    server.RegisterServerStreaming(
        kStream,
        [](rpcpio::ServerContext&,
           const StringValue& req,
           rpcpio::ServerWriter<StringValue>& writer)
            -> boost::asio::awaitable<rpcpio::Status> {
            for (int i = 0; i < 3; ++i) {
                StringValue item;
                item.set_value(req.value() + ":" + std::to_string(i));
                rpcpio::Status ws = co_await writer.Write(item);
                if (!ws.ok()) {
                    co_return ws;
                }
            }
            co_return rpcpio::Status{};
        });

    ASSERT_TRUE(server.StartUnix(sock_path).ok());

    struct stat st {};
    ASSERT_EQ(::lstat(sock_path.c_str(), &st), 0);
    EXPECT_TRUE(S_ISSOCK(st.st_mode));

    boost::asio::io_context client_ioc;
    rpcpio::Channel channel(
        client_ioc, rpcpio::UnixSocket{sock_path}, H2cOptions());

    std::optional<rpcpio::UnaryResult<StringValue>> unary_result;
    std::vector<std::string> streamed_values;
    std::optional<rpcpio::Status> stream_finish;

    boost::asio::co_spawn(
        client_ioc,
        [&]() -> boost::asio::awaitable<void> {
            rpcpio::ClientContext uctx;
            StringValue req;
            req.set_value("hello");
            unary_result = co_await channel.UnaryCall(kEcho, uctx, req);

            rpcpio::ClientContext sctx;
            StringValue sreq;
            sreq.set_value("item");
            auto reader =
                co_await channel.ServerStreamingCall(kStream, sctx, sreq);
            while (true) {
                auto next = co_await reader.Read();
                if (!next.ok() || !next->has_value()) {
                    break;
                }
                streamed_values.push_back((**next).value());
            }
            stream_finish = co_await reader.Finish();
        },
        [&](std::exception_ptr ep) {
            channel.Shutdown();
            if (ep) {
                std::rethrow_exception(ep);
            }
        });

    client_ioc.run();

    ASSERT_TRUE(unary_result.has_value());
    ASSERT_TRUE(unary_result->status.ok())
        << unary_result->status.DebugString();
    ASSERT_TRUE(unary_result->response.has_value());
    EXPECT_EQ(unary_result->response->value(), "echo:hello");

    ASSERT_TRUE(stream_finish.has_value());
    EXPECT_TRUE(stream_finish->ok()) << stream_finish->DebugString();
    EXPECT_EQ(
        streamed_values,
        (std::vector<std::string>{"item:0", "item:1", "item:2"}));

    server.Shutdown();
    server.Wait();
    EXPECT_NE(::lstat(sock_path.c_str(), &st), 0);
}

TEST(UnixSocketRpc, RejectsNonSocketPathAndReplacesStaleSocket) {
    const std::string reg_path = MakeSocketPath("reg");
    ::unlink(reg_path.c_str());
    {
        std::ofstream regular(reg_path);
        regular << "not-a-socket";
    }

    {
        boost::asio::io_context ioc;
        rpcpio::ServerOptions opts;
        opts.use_h2c = true;
        opts.num_threads = 0;
        rpcpio::Server server(ioc, opts);
        rpcpio::Status st = server.StartUnix(reg_path);
        EXPECT_EQ(st.code(), rpcpio::StatusCode::FAILED_PRECONDITION);
    }
    ::unlink(reg_path.c_str());

    const std::string stale_path = MakeSocketPath("stale");
    ::unlink(stale_path.c_str());
    {
        const int fd = ::socket(AF_UNIX, SOCK_STREAM, 0);
        ASSERT_GE(fd, 0);
        struct sockaddr_un addr {};
        addr.sun_family = AF_UNIX;
        std::snprintf(
            addr.sun_path, sizeof(addr.sun_path), "%s", stale_path.c_str());
        ASSERT_EQ(
            ::bind(fd, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)),
            0);
        ::close(fd);
    }

    boost::asio::io_context ioc;
    rpcpio::ServerOptions opts;
    opts.use_h2c = true;
    opts.num_threads = 0;
    rpcpio::Server server(ioc, opts);
    EXPECT_TRUE(server.StartUnix(stale_path).ok());
    server.Shutdown();
}

TEST(UnixSocketRpc, RejectsTlsAndEmptyPaths) {
    boost::asio::io_context ioc;

    {
        rpcpio::ServerOptions tls_opts;
        tls_opts.use_h2c = false;
        tls_opts.server_cert_file = "cert.pem";
        tls_opts.num_threads = 0;
        rpcpio::Server server(ioc, tls_opts);
        EXPECT_EQ(
            server.StartUnix(MakeSocketPath("tls")).code(),
            rpcpio::StatusCode::INVALID_ARGUMENT);
    }

    {
        rpcpio::ServerOptions h2c_opts;
        h2c_opts.use_h2c = true;
        h2c_opts.num_threads = 0;
        rpcpio::Server server(ioc, h2c_opts);
        EXPECT_EQ(
            server.StartUnix("").code(),
            rpcpio::StatusCode::INVALID_ARGUMENT);
    }

    {
        rpcpio::ChannelOptions default_tls_opts;
        rpcpio::Channel tls_channel(
            ioc, rpcpio::UnixSocket{MakeSocketPath("ctls")}, default_tls_opts);
        std::optional<rpcpio::UnaryResult<StringValue>> res;
        boost::asio::co_spawn(
            ioc,
            [&]() -> boost::asio::awaitable<void> {
                rpcpio::ClientContext ctx;
                StringValue empty_req;
                res = co_await tls_channel.UnaryCall(kEcho, ctx, empty_req);
            },
            [&](std::exception_ptr) { tls_channel.Shutdown(); });
        ioc.run();
        ASSERT_TRUE(res.has_value());
        EXPECT_EQ(res->status.code(), rpcpio::StatusCode::INVALID_ARGUMENT);
    }
}
