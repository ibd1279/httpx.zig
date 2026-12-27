//! Black-box HTTP/1 wire regression tests driven over a real loopback socket.
//!
//! Every test starts a server on an OS-assigned port, writes raw request
//! bytes, and asserts on the raw response bytes. Nothing here imports parser
//! or server internals: the product is observed only through its wire
//! behaviour (status codes, ordered responses, body bytes, connection
//! close, and whether a route handler ran).
//!
//! Oracles assert numeric status codes, never reason phrases (RFC 9110
//! renamed 413, so phrase text is not a stable contract).
const std = @import("std");
const httpServer = @import("http/core.zig");
const router = @import("../web/http/router/core.zig");
const tcp = @import("../sockets/tcp.zig");

const Server = httpServer.Server;
const Context = router.Context;
const Response = router.Response;
const Allocator = std.mem.Allocator;

const TestServer = struct {
    ioContext: tcp.IoContext,
    server: Server,
    thread: ?std.Thread = null,

    fn init(allocator: Allocator, config: httpServer.Config) !TestServer {
        var ioContext = try tcp.IoContext.init(allocator);
        errdefer ioContext.deinit();
        var server = try Server.init(allocator, ioContext.io, config);
        errdefer server.deinit();
        return .{ .ioContext = ioContext, .server = server };
    }

    fn start(self: *TestServer) !void {
        const Runner = struct {
            fn run(server: *Server) void {
                server.run();
            }
        };
        self.thread = try std.Thread.spawn(.{}, Runner.run, .{&self.server});
    }

    fn stop(self: *TestServer) void {
        self.server.stop();
        if (self.thread) |thread| {
            tcp.wakeListenerPort(self.server.localPort());
            thread.join();
            self.thread = null;
        }
    }

    fn deinit(self: *TestServer) void {
        self.stop();
        self.server.deinit();
        self.ioContext.deinit();
    }

    fn connect(self: *TestServer) !tcp.Socket {
        var socket = try tcp.connect(self.ioContext.io, "127.0.0.1", self.server.localPort());
        socket.setReadTimeoutMs(5_000);
        socket.setWriteTimeoutMs(5_000);
        return socket;
    }
};

fn lengthHandler(ctx: *Context) anyerror!Response {
    const body = try std.fmt.allocPrint(ctx.allocator, "{d}", .{ctx.body.len});
    return .{ .body = body, .contentType = "text/plain" };
}

fn pathHandler(ctx: *Context) anyerror!Response {
    return .{ .body = ctx.path, .contentType = "text/plain" };
}

// ---------------------------------------------------------------------------
// Shared helpers used by every test below.
// ---------------------------------------------------------------------------

/// Parses `HTTP/1.x NNN` at the start of a response head. Returns the numeric
/// status; fails when the bytes are not a status line (empty or truncated
/// input never yields a status).
fn parseStatus(head: []const u8) !u16 {
    if (head.len < 12) return error.MalformedStatusLine;
    if (!std.mem.startsWith(u8, head, "HTTP/1.") or head[8] != ' ') return error.MalformedStatusLine;
    for (head[9..12]) |c| {
        if (!std.ascii.isDigit(c)) return error.MalformedStatusLine;
    }
    return std.fmt.parseInt(u16, head[9..12], 10) catch error.MalformedStatusLine;
}

/// Loopback server with keep-alive enabled, one connection, one worker.
fn testConfig(maxBody: usize) httpServer.Config {
    return .{
        .host = "127.0.0.1",
        .port = 0,
        .maxBody = maxBody,
        .keepAlive = true,
        .limits = .{ .maxConnections = 1, .workers = 1 },
        .signals = .{ .enabled = false },
    };
}

/// Number of times a route handler ran. Read across threads, so atomic.
const CallCounter = std.atomic.Value(u32);

fn countCall(ctx: *Context) !void {
    const counter: *CallCounter = @ptrCast(@alignCast(ctx.userData orelse return error.MissingCallCounter));
    _ = counter.fetchAdd(1, .acq_rel);
}

/// Body is `<path>:<request body>`, so a test can see both the routed path
/// and the bytes the server decoded.
fn echoHandler(ctx: *Context) anyerror!Response {
    const body = try std.fmt.allocPrint(ctx.allocator, "{s}:{s}", .{ ctx.path, ctx.body });
    return .{ .body = body, .contentType = "text/plain" };
}

fn countedEcho(ctx: *Context) anyerror!Response {
    try countCall(ctx);
    return echoHandler(ctx);
}

fn countedPath(ctx: *Context) anyerror!Response {
    try countCall(ctx);
    return pathHandler(ctx);
}

fn countedLength(ctx: *Context) anyerror!Response {
    try countCall(ctx);
    return lengthHandler(ctx);
}

/// Buffered reader for one client socket. It consumes exactly one response at
/// a time and keeps any over-read bytes for the next read, so pipelined
/// responses can be checked in order. A peer reset is reported as
/// `error.PeerReset`: it is never presented as a clean end of stream.
const Wire = struct {
    socket: tcp.Socket,
    buffer: [4096]u8 = undefined,
    start: usize = 0,
    end: usize = 0,

    fn init(socket: tcp.Socket) Wire {
        return .{ .socket = socket };
    }

    fn buffered(self: *const Wire) []const u8 {
        return self.buffer[self.start..self.end];
    }

    /// Reads more bytes from the socket. Returns 0 only on a clean close.
    fn fill(self: *Wire) !usize {
        if (self.start == self.end) {
            self.start = 0;
            self.end = 0;
        }
        if (self.end == self.buffer.len) return error.WireBufferFull;
        const count = self.socket.read(self.buffer[self.end..]) catch |err| switch (err) {
            error.ConnectionReset => return error.PeerReset,
            error.ConnectionClosed => return error.PeerClosed,
            error.ReadFailed, error.Timeout => return err,
        };
        self.end += count;
        return count;
    }

    /// Consumes bytes up to and including `needle` and returns them.
    fn readThrough(self: *Wire, allocator: Allocator, needle: []const u8) ![]u8 {
        var out: std.ArrayList(u8) = .empty;
        errdefer out.deinit(allocator);
        var searchFrom: usize = 0;
        while (true) {
            const data = self.buffered();
            if (data.len > 0) {
                try out.appendSlice(allocator, data);
                self.start = self.end;
            }
            if (std.mem.indexOfPos(u8, out.items, searchFrom, needle)) |at| {
                const rest = out.items[at + needle.len ..];
                if (rest.len > self.buffer.len) return error.WireBufferFull;
                @memcpy(self.buffer[0..rest.len], rest);
                self.start = 0;
                self.end = rest.len;
                out.shrinkRetainingCapacity(at + needle.len);
                return out.toOwnedSlice(allocator);
            }
            if (out.items.len > 1024 * 1024) return error.ResponseTooLarge;
            searchFrom = out.items.len -| (needle.len - 1);
            if (try self.fill() == 0) {
                return if (out.items.len == 0) error.EmptyResponse else error.TruncatedResponse;
            }
        }
    }

    /// Consumes exactly `count` bytes.
    fn readExact(self: *Wire, allocator: Allocator, count: usize) ![]u8 {
        const out = try allocator.alloc(u8, count);
        errdefer allocator.free(out);
        var have: usize = 0;
        while (have < count) {
            const data = self.buffered();
            if (data.len > 0) {
                const take = @min(data.len, count - have);
                @memcpy(out[have..][0..take], data[0..take]);
                self.start += take;
                have += take;
                continue;
            }
            if (try self.fill() == 0) return error.TruncatedResponse;
        }
        return out;
    }

    /// Consumes everything until the peer closes cleanly.
    fn readToEnd(self: *Wire, allocator: Allocator) ![]u8 {
        var out: std.ArrayList(u8) = .empty;
        errdefer out.deinit(allocator);
        while (true) {
            try out.appendSlice(allocator, self.buffered());
            self.start = self.end;
            if (out.items.len > 1024 * 1024) return error.ResponseTooLarge;
            if (try self.fill() == 0) return out.toOwnedSlice(allocator);
        }
    }

    /// Reads one response (head plus its body) and leaves later bytes
    /// buffered. An interim (1xx) response is returned on its own with an
    /// empty body, so a test can see it.
    fn readOneResponse(self: *Wire, allocator: Allocator, isHead: bool) !ResponseView {
        const head = self.readThrough(allocator, "\r\n\r\n") catch |err| switch (err) {
            error.EmptyResponse => {
                std.debug.print("peer closed the connection without sending a response\n", .{});
                return error.EmptyResponse;
            },
            error.PeerReset => {
                std.debug.print("peer reset the connection before a response head arrived\n", .{});
                return error.PeerReset;
            },
            else => return err,
        };
        errdefer allocator.free(head);
        const status = try parseStatus(head);
        var contentLength: ?usize = null;
        var chunked = false;
        var lines = std.mem.splitSequence(u8, head, "\r\n");
        _ = lines.next();
        while (lines.next()) |line| {
            const colon = std.mem.indexOfScalar(u8, line, ':') orelse continue;
            const name = std.mem.trim(u8, line[0..colon], " \t");
            const value = std.mem.trim(u8, line[colon + 1 ..], " \t");
            if (std.ascii.eqlIgnoreCase(name, "content-length")) {
                contentLength = try std.fmt.parseInt(usize, value, 10);
            } else if (std.ascii.eqlIgnoreCase(name, "transfer-encoding")) {
                chunked = true;
            }
        }
        const headOnly = isHead or status < 200 or status == 204 or status == 304;
        var bodyOwned: ?[]u8 = null;
        defer if (bodyOwned) |body| allocator.free(body);
        if (!headOnly) {
            if (chunked) return error.UnsupportedResponseFraming;
            if (contentLength) |length| {
                bodyOwned = try self.readExact(allocator, length);
            } else {
                bodyOwned = try self.readToEnd(allocator);
            }
        }
        const body: []const u8 = bodyOwned orelse "";
        const all = try allocator.alloc(u8, head.len + body.len);
        @memcpy(all[0..head.len], head);
        @memcpy(all[head.len..], body);
        allocator.free(head);
        return .{
            .status = status,
            .all = all,
            .head = all[0..head.len],
            .body = all[head.len..],
        };
    }

    /// Reads the final response, skipping any interim responses.
    fn readFinalResponse(self: *Wire, allocator: Allocator, isHead: bool) !ResponseView {
        var interims: usize = 0;
        while (interims < 8) : (interims += 1) {
            const view = try self.readOneResponse(allocator, isHead);
            if (view.status >= 200) return view;
            view.deinit(allocator);
        }
        return error.TooManyInterimResponses;
    }
};

const ResponseView = struct {
    status: u16,
    /// Every byte of this response: head, blank line, then body.
    all: []u8,
    head: []const u8,
    body: []const u8,

    fn deinit(self: ResponseView, allocator: Allocator) void {
        allocator.free(self.all);
    }
};

fn expectResponseStatus(view: ResponseView, status: u16) !void {
    if (view.status != status) {
        std.debug.print("expected status {d}, received {d}: {s}\n", .{ status, view.status, view.all });
        return error.TestUnexpectedResult;
    }
}

fn expectBody(view: ResponseView, expected: []const u8) !void {
    std.testing.expectEqualStrings(expected, view.body) catch |err| {
        std.debug.print("full response: {s}\n", .{view.all});
        return err;
    };
}

fn expectCalls(counter: *const CallCounter, expected: u32) !void {
    const actual = counter.load(.acquire);
    if (actual != expected) {
        std.debug.print("expected {d} handler calls, observed {d}\n", .{ expected, actual });
        return error.TestUnexpectedResult;
    }
}

/// Reads response `index` of `total` (1-based) and requires its status and
/// body. A failure names the response, so a red test shows which response
/// was wrong or missing.
fn expectOrderedResponse(
    wire: *Wire,
    allocator: Allocator,
    index: usize,
    total: usize,
    isHead: bool,
    status: u16,
    body: []const u8,
) !void {
    const view = wire.readFinalResponse(allocator, isHead) catch |err| {
        std.debug.print("response {d} of {d} (expected status {d}, body \"{s}\"): {s}\n", .{ index, total, status, body, @errorName(err) });
        return err;
    };
    defer view.deinit(allocator);
    if (view.status != status) {
        std.debug.print("response {d} of {d}: expected status {d}, received {d}: {s}\n", .{ index, total, status, view.status, view.all });
        return error.TestUnexpectedResult;
    }
    if (!std.mem.eql(u8, view.body, body)) {
        std.debug.print("response {d} of {d}: expected body \"{s}\", received {d} body bytes: {s}\n", .{ index, total, body, view.body.len, view.all });
        return error.TestUnexpectedResult;
    }
}

/// Requires that nothing but a clean close follows: no extra bytes and no reset.
fn expectCleanClose(wire: *Wire, allocator: Allocator) !void {
    const rest = wire.readToEnd(allocator) catch |err| switch (err) {
        error.PeerReset => {
            std.debug.print("connection was reset instead of closed cleanly\n", .{});
            return error.PeerReset;
        },
        else => return err,
    };
    defer allocator.free(rest);
    if (rest.len != 0) {
        std.debug.print("expected a clean close, received {d} extra bytes: {s}\n", .{ rest.len, rest });
        return error.TestUnexpectedResult;
    }
}

const chunkedHead = "POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n";

/// Head suffix for requests that must share a read with a following request.
/// Keep such a head longer than 32 bytes: a head of exactly 32 bytes can be
/// consumed by the server's first read of a connection on its own, which
/// leaves the following bytes unread and lets a broken implementation pass.
const paddedHead = "HTTP/1.1\r\nHost: x\r\nX-Probe: coalesced\r\n\r\n";

/// Same padded head, asking the server to close after the response.
const closeHead = "HTTP/1.1\r\nHost: x\r\nX-Probe: coalesced\r\nConnection: close\r\n\r\n";

/// Server with a small body limit and one counted echo route, plus a client
/// connection, for chunked-framing probes. The caller owns this value and
/// calls `start` on it in place: the route keeps the address of `calls`.
const ChunkProbe = struct {
    fixture: TestServer = undefined,
    calls: CallCounter = .init(0),
    socket: tcp.Socket = undefined,
    wire: Wire = undefined,

    fn start(self: *ChunkProbe, allocator: Allocator, maxBody: usize) !void {
        self.fixture = try TestServer.init(allocator, testConfig(maxBody));
        errdefer self.fixture.deinit();
        try self.fixture.server.router.post("/echo", countedEcho, .{ .userData = &self.calls });
        try self.fixture.start();
        self.socket = try self.fixture.connect();
        self.wire = Wire.init(self.socket);
    }

    fn send(self: *ChunkProbe, bytes: []const u8) !void {
        try self.socket.writeAll(bytes);
    }

    fn finishWrite(self: *ChunkProbe) void {
        self.socket.shutdownWrite();
    }

    fn deinit(self: *ChunkProbe) void {
        self.socket.close();
        self.fixture.deinit();
    }
};

// ---------------------------------------------------------------------------
// Focused controls. Each test names one wire behaviour.
// ---------------------------------------------------------------------------

/// Sends a POST with a declared Content-Length followed by `payload`, then
/// reads the final response through the buffered reader.
fn requestWithDeclaredLength(allocator: Allocator, config: httpServer.Config, declared: usize, payload: []const u8) !ResponseView {
    var fixture = try TestServer.init(allocator, config);
    defer fixture.deinit();
    try fixture.server.router.post("/length", lengthHandler, .{});
    try fixture.start();
    var socket = try fixture.connect();
    defer socket.close();
    var headBuffer: [256]u8 = undefined;
    const head = try std.fmt.bufPrint(&headBuffer, "POST /length HTTP/1.1\r\nHost: x\r\nContent-Length: {d}\r\nConnection: close\r\n\r\n", .{declared});
    try socket.writeAll(head);
    try socket.writeAll(payload);
    var wire = Wire.init(socket);
    return wire.readFinalResponse(allocator, false);
}

test "HTTP/1 wire regression: content-length accepts a body above the parser default within server maxBody" {
    const allocator = std.testing.allocator;
    const mib = 1024 * 1024;
    const bodyLength = 64 * mib + 1;
    var fixture = try TestServer.init(allocator, .{
        .host = "127.0.0.1",
        .port = 0,
        .maxBody = 128 * mib,
        .limits = .{ .maxConnections = 1, .workers = 1 },
        .signals = .{ .enabled = false },
    });
    defer fixture.deinit();
    try fixture.server.router.post("/length", lengthHandler, .{});
    try fixture.start();
    var socket = try fixture.connect();
    defer socket.close();
    var headBuffer: [256]u8 = undefined;
    const head = try std.fmt.bufPrint(&headBuffer, "POST /length HTTP/1.1\r\nHost: x\r\nContent-Length: {d}\r\nConnection: close\r\n\r\n", .{bodyLength});
    try socket.writeAll(head);
    const block = try allocator.alloc(u8, 64 * 1024);
    defer allocator.free(block);
    @memset(block, 'a');
    var sent: usize = 0;
    while (sent < bodyLength) {
        const count = @min(block.len, bodyLength - sent);
        socket.writeAll(block[0..count]) catch |err| switch (err) {
            error.ConnectionReset, error.WriteFailed => break,
            else => return err,
        };
        sent += count;
    }
    var wire = Wire.init(socket);
    const view = try wire.readFinalResponse(allocator, false);
    defer view.deinit(allocator);
    try expectResponseStatus(view, 200);
    const expectedBody = try std.fmt.allocPrint(allocator, "{d}", .{bodyLength});
    defer allocator.free(expectedBody);
    try expectBody(view, expectedBody);
}

test "HTTP/1 wire regression: content-length above server maxBody returns 413 above the parser default" {
    const allocator = std.testing.allocator;
    const mib = 1024 * 1024;
    const view = try requestWithDeclaredLength(allocator, .{
        .host = "127.0.0.1",
        .port = 0,
        .maxBody = 128 * mib,
        .limits = .{ .maxConnections = 1, .workers = 1 },
        .signals = .{ .enabled = false },
    }, 128 * mib + 1, "");
    defer view.deinit(allocator);
    try expectResponseStatus(view, 413);
}

test "HTTP/1 wire regression: content-length below, at, and above server maxBody keeps its boundary behavior" {
    const allocator = std.testing.allocator;
    const config = httpServer.Config{
        .host = "127.0.0.1",
        .port = 0,
        .maxBody = 8,
        .limits = .{ .maxConnections = 1, .workers = 1 },
        .signals = .{ .enabled = false },
    };
    const belowLimit = try requestWithDeclaredLength(allocator, config, 7, "1234567");
    defer belowLimit.deinit(allocator);
    try expectResponseStatus(belowLimit, 200);
    try expectBody(belowLimit, "7");
    const atLimit = try requestWithDeclaredLength(allocator, config, 8, "12345678");
    defer atLimit.deinit(allocator);
    try expectResponseStatus(atLimit, 200);
    try expectBody(atLimit, "8");
    const overLimit = try requestWithDeclaredLength(allocator, config, 9, "");
    defer overLimit.deinit(allocator);
    try expectResponseStatus(overLimit, 413);
}

test "HTTP/1 wire regression: chunked body above server maxBody returns 413 above the parser default" {
    const allocator = std.testing.allocator;
    const mib = 1024 * 1024;
    var fixture = try TestServer.init(allocator, .{
        .host = "127.0.0.1",
        .port = 0,
        .maxBody = 64 * mib,
        .limits = .{ .maxConnections = 1, .workers = 1 },
        .signals = .{ .enabled = false },
    });
    defer fixture.deinit();
    try fixture.server.router.post("/length", lengthHandler, .{});
    try fixture.start();
    var socket = try fixture.connect();
    defer socket.close();
    try socket.writeAll("POST /length HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n");
    var sizeBuffer: [64]u8 = undefined;
    const chunkLength = 64 * mib + 1;
    const size = try std.fmt.bufPrint(&sizeBuffer, "{x}\r\n", .{chunkLength});
    try socket.writeAll(size);
    const block = try allocator.alloc(u8, 64 * 1024);
    defer allocator.free(block);
    @memset(block, 'a');
    var sent: usize = 0;
    var writeFailed = false;
    while (sent < chunkLength and !writeFailed) {
        const count = @min(block.len, chunkLength - sent);
        socket.writeAll(block[0..count]) catch |err| switch (err) {
            error.ConnectionReset, error.WriteFailed => {
                writeFailed = true;
                break;
            },
            else => return err,
        };
        sent += count;
    }
    if (!writeFailed) {
        socket.writeAll("\r\n0\r\n\r\n") catch |err| switch (err) {
            error.ConnectionReset, error.WriteFailed => {},
            else => return err,
        };
    }
    var wire = Wire.init(socket);
    const view = try wire.readFinalResponse(allocator, false);
    defer view.deinit(allocator);
    try expectResponseStatus(view, 413);
}

test "HTTP/1 wire regression: pipelined requests preserve the buffered tail and response order" {
    const allocator = std.testing.allocator;
    var fixture = try TestServer.init(allocator, .{
        .host = "127.0.0.1",
        .port = 0,
        .keepAlive = true,
        .limits = .{ .maxConnections = 1, .workers = 1 },
        .signals = .{ .enabled = false },
    });
    defer fixture.deinit();
    try fixture.server.router.get("/first", pathHandler, .{});
    try fixture.server.router.get("/second", pathHandler, .{});
    try fixture.start();
    var socket = try fixture.connect();
    defer socket.close();
    var wire = Wire.init(socket);

    // Both heads are longer than 32 bytes, so the second request is read
    // together with the end of the first head, before response 1 is written.
    try socket.writeAll(
        "GET /first HTTP/1.1\r\nHost: x\r\nX-Probe: coalesced\r\nConnection: keep-alive\r\n\r\n" ++
            "GET /second " ++ closeHead,
    );
    try expectOrderedResponse(&wire, allocator, 1, 2, false, 200, "/first");
    try expectOrderedResponse(&wire, allocator, 2, 2, false, 200, "/second");
    try expectCleanClose(&wire, allocator);
}

test "HTTP/1 wire regression: truncated content-length returns 400 instead of silent EOF" {
    const allocator = std.testing.allocator;
    var fixture = try TestServer.init(allocator, .{
        .host = "127.0.0.1",
        .port = 0,
        .limits = .{ .maxConnections = 1, .workers = 1 },
        .signals = .{ .enabled = false },
    });
    defer fixture.deinit();
    var calls = CallCounter.init(0);
    try fixture.server.router.post("/length", countedLength, .{ .userData = &calls });
    try fixture.start();
    var socket = try fixture.connect();
    defer socket.close();
    try socket.writeAll("POST /length HTTP/1.1\r\nHost: x\r\nContent-Length: 10\r\nConnection: close\r\n\r\nabc");
    socket.shutdownWrite();
    var wire = Wire.init(socket);
    const view = try wire.readFinalResponse(allocator, false);
    defer view.deinit(allocator);
    try expectResponseStatus(view, 400);
    try std.testing.expectEqual(@as(u32, 0), calls.load(.acquire));
}

test "HTTP/1 wire regression: sequential requests reuse one keep-alive connection" {
    const allocator = std.testing.allocator;
    var fixture = try TestServer.init(allocator, testConfig(1024));
    defer fixture.deinit();
    var calls = CallCounter.init(0);
    try fixture.server.router.get("/first", countedPath, .{ .userData = &calls });
    try fixture.server.router.get("/second", countedPath, .{ .userData = &calls });
    try fixture.start();
    var socket = try fixture.connect();
    defer socket.close();
    var wire = Wire.init(socket);

    try socket.writeAll("GET /first HTTP/1.1\r\nHost: x\r\n\r\n");
    try expectOrderedResponse(&wire, allocator, 1, 2, false, 200, "/first");
    try socket.writeAll("GET /second HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
    try expectOrderedResponse(&wire, allocator, 2, 2, false, 200, "/second");
    try expectCleanClose(&wire, allocator);
    try expectCalls(&calls, 2);
}

test "HTTP/1 wire regression: chunked body arriving after 100-continue keeps the request head" {
    const allocator = std.testing.allocator;
    var probe = ChunkProbe{};
    defer probe.deinit();
    try probe.start(allocator, 1024);

    // The head travels alone. The server only sends 100-continue once it has
    // parsed the head, so the chunks below cannot share the head's read.
    try probe.send("POST /echo HTTP/1.1\r\nHost: x\r\nExpect: 100-continue\r\nTransfer-Encoding: chunked\r\n\r\n");
    {
        const interim = try probe.wire.readOneResponse(allocator, false);
        defer interim.deinit(allocator);
        try expectResponseStatus(interim, 100);
    }
    try probe.send("5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n");

    const final = try probe.wire.readFinalResponse(allocator, false);
    defer final.deinit(allocator);
    try expectResponseStatus(final, 200);
    try expectBody(final, "/echo:hello world");
    try expectCalls(&probe.calls, 1);
}

test "HTTP/1 wire regression: a single chunk over a small limit returns 413 without dispatch" {
    const allocator = std.testing.allocator;
    var probe = ChunkProbe{};
    defer probe.deinit();
    try probe.start(allocator, 8);
    try probe.send(chunkedHead ++ "9\r\n123456789\r\n0\r\n\r\n");
    const view = try probe.wire.readFinalResponse(allocator, false);
    defer view.deinit(allocator);
    try expectResponseStatus(view, 413);
    try expectCalls(&probe.calls, 0);
}

test "HTTP/1 wire regression: cumulative chunks over a small limit return 413 without dispatch" {
    const allocator = std.testing.allocator;
    var probe = ChunkProbe{};
    defer probe.deinit();
    try probe.start(allocator, 8);
    // Each chunk fits the limit of 8; together they decode to 10 bytes.
    try probe.send(chunkedHead ++ "5\r\naaaaa\r\n5\r\nbbbbb\r\n0\r\n\r\n");
    const view = try probe.wire.readFinalResponse(allocator, false);
    defer view.deinit(allocator);
    try expectResponseStatus(view, 413);
    try expectCalls(&probe.calls, 0);
}

test "HTTP/1 wire regression: a chunked body exactly at a small limit is accepted" {
    const allocator = std.testing.allocator;
    var probe = ChunkProbe{};
    defer probe.deinit();
    try probe.start(allocator, 8);
    try probe.send(chunkedHead ++ "8\r\n12345678\r\n0\r\n\r\n");
    const view = try probe.wire.readFinalResponse(allocator, false);
    defer view.deinit(allocator);
    try expectResponseStatus(view, 200);
    try expectBody(view, "/echo:12345678");
    try expectCalls(&probe.calls, 1);
}

test "HTTP/1 wire regression: a 17-digit chunk size returns 413 without dispatch" {
    const allocator = std.testing.allocator;
    var probe = ChunkProbe{};
    defer probe.deinit();
    try probe.start(allocator, 1024);
    // The chunk-size grammar does not bound its length, so an oversized
    // numeral is a body-limit failure, not malformed framing: 413, not 400.
    try probe.send(chunkedHead ++ "10000000000000000\r\n");
    const view = try probe.wire.readFinalResponse(allocator, false);
    defer view.deinit(allocator);
    try expectResponseStatus(view, 413);
    try expectCalls(&probe.calls, 0);
}

test "HTTP/1 wire regression: chunk data followed by a bad CRLF returns 400 without dispatch" {
    const allocator = std.testing.allocator;
    var probe = ChunkProbe{};
    defer probe.deinit();
    try probe.start(allocator, 8);
    // The 5-byte chunk fits the limit of 8, so this is malformed framing,
    // not a limit overflow: it must be 400, never 413.
    try probe.send(chunkedHead ++ "5\r\nhelloXX");
    const view = try probe.wire.readFinalResponse(allocator, false);
    defer view.deinit(allocator);
    try expectResponseStatus(view, 400);
    try expectCalls(&probe.calls, 0);
}

test "HTTP/1 wire regression: clean EOF after a chunked head with an incomplete body returns 400 without dispatch" {
    const allocator = std.testing.allocator;
    var probe = ChunkProbe{};
    defer probe.deinit();
    try probe.start(allocator, 1024);
    try probe.send(chunkedHead ++ "5\r\nhel");
    probe.finishWrite();
    const view = try probe.wire.readFinalResponse(allocator, false);
    defer view.deinit(allocator);
    try expectResponseStatus(view, 400);
    try expectCalls(&probe.calls, 0);
}

test "HTTP/1 wire regression: oversized content-length with expect 100-continue returns 413 with no interim response" {
    const allocator = std.testing.allocator;
    var fixture = try TestServer.init(allocator, testConfig(8));
    defer fixture.deinit();
    var calls = CallCounter.init(0);
    try fixture.server.router.post("/echo", countedEcho, .{ .userData = &calls });
    try fixture.start();
    var socket = try fixture.connect();
    defer socket.close();
    var wire = Wire.init(socket);

    // Declared length 9 against a limit of 8. No body is sent: the first
    // bytes on the wire show whether the client was invited to upload.
    try socket.writeAll("POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 9\r\nExpect: 100-continue\r\n\r\n");
    const first = try wire.readOneResponse(allocator, false);
    defer first.deinit(allocator);
    try expectResponseStatus(first, 413);
    try expectCalls(&calls, 0);
}

/// Registers the counted routes shared by the pipelining controls.
fn registerPipelineRoutes(server: *Server, calls: *CallCounter) !void {
    try server.router.get("/first", countedPath, .{ .userData = calls });
    try server.router.get("/second", countedPath, .{ .userData = calls });
    try server.router.get("/third", countedPath, .{ .userData = calls });
    try server.router.get("/after", countedPath, .{ .userData = calls });
    try server.router.post("/cl", countedEcho, .{ .userData = calls });
    try server.router.post("/chunked", countedEcho, .{ .userData = calls });
    try server.router.post("/length", countedLength, .{ .userData = calls });
}

test "HTTP/1 wire regression: coalesced pipelined requests with content-length and chunked bodies answer in order" {
    const allocator = std.testing.allocator;
    var fixture = try TestServer.init(allocator, testConfig(1024));
    defer fixture.deinit();
    var calls = CallCounter.init(0);
    try registerPipelineRoutes(&fixture.server, &calls);
    try fixture.start();
    var socket = try fixture.connect();
    defer socket.close();
    var wire = Wire.init(socket);

    try socket.writeAll(
        "POST /cl HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n\r\nhello" ++
            "POST /chunked HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nworld\r\n0\r\n\r\n" ++
            "GET /after HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
    );

    // /cl and /chunked use the echo handler (path, colon, body); /after uses
    // the path handler (path only).
    const expectedBodies = [_][]const u8{ "/cl:hello", "/chunked:world", "/after" };
    for (expectedBodies, 1..) |expected, index| {
        try expectOrderedResponse(&wire, allocator, index, expectedBodies.len, false, 200, expected);
    }
    try expectCleanClose(&wire, allocator);
    try expectCalls(&calls, 3);
}

test "HTTP/1 wire regression: a split request head is carried across a response boundary" {
    const allocator = std.testing.allocator;
    var fixture = try TestServer.init(allocator, testConfig(1024));
    defer fixture.deinit();
    var calls = CallCounter.init(0);
    try registerPipelineRoutes(&fixture.server, &calls);
    try fixture.start();
    var socket = try fixture.connect();
    defer socket.close();
    var wire = Wire.init(socket);

    // Request 1 plus the start of request 2 in one write. Request 1's head is
    // longer than 32 bytes, so the partial second head is read together with
    // the end of the first head, before response 1 is written.
    try socket.writeAll("GET /first " ++ paddedHead ++ "GET /sec");
    try expectOrderedResponse(&wire, allocator, 1, 2, false, 200, "/first");
    // Only now does the rest of request 2 arrive.
    try socket.writeAll("ond HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
    try expectOrderedResponse(&wire, allocator, 2, 2, false, 200, "/second");
    try expectCleanClose(&wire, allocator);
    try expectCalls(&calls, 2);
}

test "HTTP/1 wire regression: a pipelined HEAD response has a head and no body" {
    const allocator = std.testing.allocator;
    var fixture = try TestServer.init(allocator, testConfig(1024));
    defer fixture.deinit();
    var calls = CallCounter.init(0);
    try registerPipelineRoutes(&fixture.server, &calls);
    try fixture.start();
    var socket = try fixture.connect();
    defer socket.close();
    var wire = Wire.init(socket);

    try socket.writeAll(
        "GET /first " ++ paddedHead ++
            "HEAD /second " ++ paddedHead ++
            "GET /third HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
    );

    try expectOrderedResponse(&wire, allocator, 1, 3, false, 200, "/first");
    // A HEAD response is head-only even when it states a Content-Length.
    try expectOrderedResponse(&wire, allocator, 2, 3, true, 200, "");
    try expectOrderedResponse(&wire, allocator, 3, 3, false, 200, "/third");
    try expectCleanClose(&wire, allocator);
    try expectCalls(&calls, 3);
}

test "HTTP/1 wire regression: complete pipelined requests answer before a partial later head" {
    const allocator = std.testing.allocator;
    var fixture = try TestServer.init(allocator, testConfig(1024));
    defer fixture.deinit();
    var calls = CallCounter.init(0);
    try registerPipelineRoutes(&fixture.server, &calls);
    try fixture.start();
    var socket = try fixture.connect();
    defer socket.close();
    var wire = Wire.init(socket);

    // Two complete requests and the beginning of a third, in one write. The
    // first two heads are longer than 32 bytes, so all three requests are
    // read together before any response is written.
    try socket.writeAll(
        "GET /first " ++ paddedHead ++
            "GET /second " ++ paddedHead ++
            "GET /third HTTP/1.1\r\nHo",
    );
    try expectOrderedResponse(&wire, allocator, 1, 3, false, 200, "/first");
    try expectOrderedResponse(&wire, allocator, 2, 3, false, 200, "/second");
    try socket.writeAll("st: x\r\nConnection: close\r\n\r\n");
    try expectOrderedResponse(&wire, allocator, 3, 3, false, 200, "/third");
    try expectCleanClose(&wire, allocator);
    try expectCalls(&calls, 3);
}

test "HTTP/1 wire regression: a pipelined tail after connection close gets exactly one response" {
    const allocator = std.testing.allocator;
    var fixture = try TestServer.init(allocator, testConfig(1024));
    defer fixture.deinit();
    var calls = CallCounter.init(0);
    try registerPipelineRoutes(&fixture.server, &calls);
    try fixture.start();
    var socket = try fixture.connect();
    defer socket.close();
    var wire = Wire.init(socket);

    // The first head is longer than 32 bytes, so the tail is read together
    // with the end of the first head, before the close response is written.
    try socket.writeAll("GET /first " ++ closeHead ++ "GET /second " ++ paddedHead);
    const view = try wire.readFinalResponse(allocator, false);
    defer view.deinit(allocator);
    try expectResponseStatus(view, 200);
    try expectBody(view, "/first");
    try expectCleanClose(&wire, allocator);
    try expectCalls(&calls, 1);
}

/// Sends a refused request followed by a valid one in a single write and
/// requires that only the refusal is answered.
fn refusedRequestWithTail(allocator: Allocator, refused: []const u8, expected: u16) !void {
    var fixture = try TestServer.init(allocator, testConfig(8));
    defer fixture.deinit();
    var calls = CallCounter.init(0);
    try registerPipelineRoutes(&fixture.server, &calls);
    try fixture.start();
    var socket = try fixture.connect();
    defer socket.close();
    var wire = Wire.init(socket);

    // The refused request and the valid request behind it go out in one
    // write, so the server reads both before it answers the first.
    const pipeline = try std.mem.concat(allocator, u8, &.{ refused, "GET /first " ++ paddedHead });
    defer allocator.free(pipeline);
    try socket.writeAll(pipeline);
    const view = try wire.readFinalResponse(allocator, false);
    defer view.deinit(allocator);
    try expectResponseStatus(view, expected);
    try expectCleanClose(&wire, allocator);
    try expectCalls(&calls, 0);
}

test "HTTP/1 wire regression: a pipelined tail after a refused request gets no second response" {
    const allocator = std.testing.allocator;
    // Declared length 9 against a limit of 8.
    try refusedRequestWithTail(allocator, "POST /length HTTP/1.1\r\nHost: x\r\nContent-Length: 9\r\n\r\n", 413);
    // A Content-Length that is not a number.
    try refusedRequestWithTail(allocator, "POST /length HTTP/1.1\r\nHost: x\r\nContent-Length: abc\r\n\r\n", 400);
}

test "HTTP/1 wire regression: clean EOF between keep-alive requests stays silent" {
    const allocator = std.testing.allocator;
    var fixture = try TestServer.init(allocator, testConfig(1024));
    defer fixture.deinit();
    var calls = CallCounter.init(0);
    try registerPipelineRoutes(&fixture.server, &calls);
    try fixture.start();
    var socket = try fixture.connect();
    defer socket.close();
    var wire = Wire.init(socket);

    try socket.writeAll("GET /first HTTP/1.1\r\nHost: x\r\n\r\n");
    {
        const first = try wire.readFinalResponse(allocator, false);
        defer first.deinit(allocator);
        try expectResponseStatus(first, 200);
        try expectBody(first, "/first");
    }
    // The client closes between requests, with no request in progress.
    socket.shutdownWrite();
    try expectCleanClose(&wire, allocator);
    try expectCalls(&calls, 1);
}

test "HTTP/1 wire regression: clean EOF during an incomplete request head stays silent" {
    const allocator = std.testing.allocator;
    // A head that was never finished, and bytes that are not a request line.
    const unfinished = [_][]const u8{ "GET /first HTTP/1.1\r\nHo", "not-http\r\n" };
    for (unfinished) |request| {
        var fixture = try TestServer.init(allocator, testConfig(1024));
        defer fixture.deinit();
        var calls = CallCounter.init(0);
        try registerPipelineRoutes(&fixture.server, &calls);
        try fixture.start();
        var socket = try fixture.connect();
        defer socket.close();
        var wire = Wire.init(socket);

        try socket.writeAll(request);
        socket.shutdownWrite();
        expectCleanClose(&wire, allocator) catch |err| {
            std.debug.print("after sending unfinished head \"{s}\" and closing the write side\n", .{request});
            return err;
        };
        try expectCalls(&calls, 0);
    }
}

/// Route whose request hands the connection to `echoTakeover`.
fn takeoverRoute(ctx: *Context) anyerror!Response {
    ctx.takeOver(.{ .handler = echoTakeover });
    return .{ .status = 200, .body = "" };
}

/// Takeover handler: reports how many bytes were already buffered with the
/// request, echoes them, then echoes the next 6 bytes read from the wire.
fn echoTakeover(ctx: *Context, stream: router.UpgradeTransport, buffered: []const u8) anyerror!void {
    try countCall(ctx);
    var label: [16]u8 = undefined;
    try stream.writeAll(try std.fmt.bufPrint(&label, "[{d}]", .{buffered.len}));
    try stream.writeAll(buffered);
    var echoed: [6]u8 = undefined;
    var have: usize = 0;
    while (have < echoed.len) {
        const count = try stream.read(echoed[have..]);
        if (count == 0) return error.UnexpectedEof;
        have += count;
    }
    try stream.writeAll(&echoed);
}

test "HTTP/1 wire regression: connection takeover receives a coalesced first buffered frame" {
    const allocator = std.testing.allocator;
    var fixture = try TestServer.init(allocator, testConfig(1024));
    defer fixture.deinit();
    var calls = CallCounter.init(0);
    try fixture.server.router.get("/upgrade", takeoverRoute, .{ .userData = &calls });
    try fixture.start();
    var socket = try fixture.connect();
    defer socket.close();
    var wire = Wire.init(socket);

    // The request head and the first frame of the taken-over protocol
    // travel in one write, and the head is longer than 32 bytes, so the
    // frame is already buffered when the takeover handler runs.
    try socket.writeAll("GET /upgrade " ++ paddedHead ++ "FIRST");

    const announced = try wire.readExact(allocator, "[5]FIRST".len);
    defer allocator.free(announced);
    try std.testing.expectEqualStrings("[5]FIRST", announced);

    try socket.writeAll("SECOND");
    const echoed = try wire.readExact(allocator, "SECOND".len);
    defer allocator.free(echoed);
    try std.testing.expectEqualStrings("SECOND", echoed);

    // The takeover handler has returned, so the server closes once.
    try expectCleanClose(&wire, allocator);
    try expectCalls(&calls, 1);
}

/// Completes a takeover exchange: reads the handler's announcement of the
/// frame buffered with the request, sends a second frame, reads its echo,
/// and requires the server to close cleanly afterwards.
fn expectTakeoverExchange(wire: *Wire, socket: *tcp.Socket, allocator: Allocator, announced: []const u8) !void {
    const first = try wire.readExact(allocator, announced.len);
    defer allocator.free(first);
    try std.testing.expectEqualStrings(announced, first);
    try socket.writeAll("SECOND");
    const echoed = try wire.readExact(allocator, "SECOND".len);
    defer allocator.free(echoed);
    try std.testing.expectEqualStrings("SECOND", echoed);
    try expectCleanClose(wire, allocator);
}

/// Path handler whose response asks the server to close the connection.
fn closingPathHandler(ctx: *Context) anyerror!Response {
    try countCall(ctx);
    return .{
        .body = ctx.path,
        .contentType = "text/plain",
        .headers = &.{.{ .name = "Connection", .value = "close" }},
    };
}

test "HTTP/1 wire regression: connection takeover after a content-length body receives the coalesced frame" {
    const allocator = std.testing.allocator;
    var fixture = try TestServer.init(allocator, testConfig(1024));
    defer fixture.deinit();
    var calls = CallCounter.init(0);
    try fixture.server.router.post("/upgrade", takeoverRoute, .{ .userData = &calls });
    try fixture.start();
    var socket = try fixture.connect();
    defer socket.close();
    var wire = Wire.init(socket);

    // The 5-byte body and the first frame of the taken-over protocol are
    // read together with the request head.
    try socket.writeAll("POST /upgrade HTTP/1.1\r\nHost: x\r\nX-Probe: coalesced\r\nContent-Length: 5\r\n\r\nhello" ++ "FRAME");
    try expectTakeoverExchange(&wire, &socket, allocator, "[5]FRAME");
    try expectCalls(&calls, 1);
}

test "HTTP/1 wire regression: connection takeover after a fragmented chunked body receives the tail" {
    const allocator = std.testing.allocator;
    var fixture = try TestServer.init(allocator, testConfig(1024));
    defer fixture.deinit();
    var calls = CallCounter.init(0);
    try fixture.server.router.post("/upgrade", takeoverRoute, .{ .userData = &calls });
    try fixture.start();
    var socket = try fixture.connect();
    defer socket.close();
    var wire = Wire.init(socket);

    try socket.writeAll("POST /upgrade HTTP/1.1\r\nHost: x\r\nExpect: 100-continue\r\nTransfer-Encoding: chunked\r\n\r\n");
    {
        const interim = try wire.readOneResponse(allocator, false);
        defer interim.deinit(allocator);
        try expectResponseStatus(interim, 100);
    }
    // The chunks, the terminating chunk and the first frame arrive together
    // in a later read.
    try socket.writeAll("5\r\nhello\r\n0\r\n\r\n" ++ "FRAME1");
    try expectTakeoverExchange(&wire, &socket, allocator, "[6]FRAME1");
    try expectCalls(&calls, 1);
}

test "HTTP/1 wire regression: the per-connection request limit stops with pending input and one response" {
    const allocator = std.testing.allocator;
    var config = testConfig(1024);
    config.maxRequestsPerConn = 1;
    var fixture = try TestServer.init(allocator, config);
    defer fixture.deinit();
    var calls = CallCounter.init(0);
    try registerPipelineRoutes(&fixture.server, &calls);
    try fixture.start();
    var socket = try fixture.connect();
    defer socket.close();
    var wire = Wire.init(socket);

    try socket.writeAll("GET /first " ++ paddedHead ++ "GET /second " ++ paddedHead);
    try expectOrderedResponse(&wire, allocator, 1, 1, false, 200, "/first");
    try expectCleanClose(&wire, allocator);
    try expectCalls(&calls, 1);
}

test "HTTP/1 wire regression: a response that requests connection close discards a pipelined tail" {
    const allocator = std.testing.allocator;
    var fixture = try TestServer.init(allocator, testConfig(1024));
    defer fixture.deinit();
    var calls = CallCounter.init(0);
    try fixture.server.router.get("/closing", closingPathHandler, .{ .userData = &calls });
    try fixture.server.router.get("/second", countedPath, .{ .userData = &calls });
    try fixture.start();
    var socket = try fixture.connect();
    defer socket.close();
    var wire = Wire.init(socket);

    try socket.writeAll("GET /closing " ++ paddedHead ++ "GET /second " ++ paddedHead);
    try expectOrderedResponse(&wire, allocator, 1, 1, false, 200, "/closing");
    try expectCleanClose(&wire, allocator);
    try expectCalls(&calls, 1);
}

test "HTTP/1 wire regression: a pipeline larger than the head buffer is answered in order" {
    const allocator = std.testing.allocator;
    var fixture = try TestServer.init(allocator, testConfig(1024));
    defer fixture.deinit();
    var calls = CallCounter.init(0);
    try registerPipelineRoutes(&fixture.server, &calls);
    try fixture.start();
    var socket = try fixture.connect();
    defer socket.close();
    var wire = Wire.init(socket);

    // 801 requests of 52 or 53 bytes: about 41 KiB, more than the 32 KiB head
    // buffer, sent in one write.
    const many = 800;
    var pipeline: std.ArrayList(u8) = .empty;
    defer pipeline.deinit(allocator);
    for (0..many) |_| try pipeline.appendSlice(allocator, "GET /first " ++ paddedHead);
    try pipeline.appendSlice(allocator, "GET /second " ++ closeHead);
    try std.testing.expect(pipeline.items.len > httpServer.maxHeadBytes);
    try socket.writeAll(pipeline.items);

    const total = many + 1;
    for (0..many) |i| {
        try expectOrderedResponse(&wire, allocator, i + 1, total, false, 200, "/first");
    }
    try expectOrderedResponse(&wire, allocator, total, total, false, 200, "/second");
    try expectCleanClose(&wire, allocator);
    try expectCalls(&calls, total);
}

/// Requires the server's bytes-in counter to have grown by exactly the bytes
/// one connection sent. A byte is counted when it is read from the socket;
/// input carried from one request to the next was already counted.
fn expectBytesCountedOnce(server: *const Server, initial: u64, sent: usize, label: []const u8) !void {
    const counted = server.metricsSnapshot().bytesIn - initial;
    if (counted != sent) {
        std.debug.print("{s}: expected bytes in to grow by {d} (the bytes sent), grew by {d}\n", .{ label, sent, counted });
        return error.TestUnexpectedResult;
    }
}

test "HTTP/1 wire regression: bytes in counts each pipelined request byte once" {
    const allocator = std.testing.allocator;
    var fixture = try TestServer.init(allocator, testConfig(1024));
    defer fixture.deinit();
    var calls = CallCounter.init(0);
    try registerPipelineRoutes(&fixture.server, &calls);
    try fixture.start();
    var socket = try fixture.connect();
    defer socket.close();
    var wire = Wire.init(socket);
    const initial = fixture.server.metricsSnapshot().bytesIn;

    // Both heads are longer than 32 bytes, so the second request is read
    // together with the first and carried to the next request.
    const pipeline = "GET /first " ++ paddedHead ++ "GET /second " ++ closeHead;
    try socket.writeAll(pipeline);
    try expectOrderedResponse(&wire, allocator, 1, 2, false, 200, "/first");
    try expectOrderedResponse(&wire, allocator, 2, 2, false, 200, "/second");
    try expectCleanClose(&wire, allocator);
    try expectCalls(&calls, 2);
    try expectBytesCountedOnce(&fixture.server, initial, pipeline.len, "two pipelined requests in one write");
}

test "HTTP/1 wire regression: bytes in counts sequentially sent requests once each" {
    const allocator = std.testing.allocator;
    var fixture = try TestServer.init(allocator, testConfig(1024));
    defer fixture.deinit();
    var calls = CallCounter.init(0);
    try registerPipelineRoutes(&fixture.server, &calls);
    try fixture.start();
    var socket = try fixture.connect();
    defer socket.close();
    var wire = Wire.init(socket);
    const initial = fixture.server.metricsSnapshot().bytesIn;

    // Sent one at a time, each request is read on its own, with nothing carried.
    const first = "GET /first " ++ paddedHead;
    try socket.writeAll(first);
    try expectOrderedResponse(&wire, allocator, 1, 2, false, 200, "/first");
    const second = "GET /second " ++ closeHead;
    try socket.writeAll(second);
    try expectOrderedResponse(&wire, allocator, 2, 2, false, 200, "/second");
    try expectCleanClose(&wire, allocator);
    try expectCalls(&calls, 2);
    try expectBytesCountedOnce(&fixture.server, initial, first.len + second.len, "two sequential requests");
}
