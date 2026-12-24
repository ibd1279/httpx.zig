const std = @import("std");
const httpServer = @import("httpServer.zig");
const router = @import("../web/router/router.zig");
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

fn readResponse(socket: *const tcp.Socket, allocator: Allocator) ![]u8 {
    var wire: std.ArrayList(u8) = .empty;
    errdefer wire.deinit(allocator);
    var buffer: [4096]u8 = undefined;
    var expected: ?usize = null;
    while (wire.items.len < 1024 * 1024) {
        if (expected) |length| {
            if (wire.items.len >= length) break;
        } else if (std.mem.indexOf(u8, wire.items, "\r\n\r\n")) |headEnd| {
            const head = wire.items[0..headEnd];
            var lines = std.mem.splitSequence(u8, head, "\r\n");
            _ = lines.next();
            var contentLength: ?usize = null;
            while (lines.next()) |line| {
                const colon = std.mem.indexOfScalar(u8, line, ':') orelse continue;
                if (!std.ascii.eqlIgnoreCase(std.mem.trim(u8, line[0..colon], " \t"), "content-length")) continue;
                contentLength = try std.fmt.parseInt(usize, std.mem.trim(u8, line[colon + 1 ..], " \t"), 10);
            }
            expected = headEnd + 4 + (contentLength orelse return error.MissingContentLength);
        }
        const count = socket.read(&buffer) catch |err| switch (err) {
            error.ConnectionReset, error.ConnectionClosed => break,
            else => return err,
        };
        if (count == 0) break;
        try wire.appendSlice(allocator, buffer[0..count]);
    }
    if (expected) |length| {
        if (wire.items.len < length) return error.TruncatedResponse;
        wire.shrinkRetainingCapacity(length);
    }
    return wire.toOwnedSlice(allocator);
}

fn readToEnd(socket: *const tcp.Socket, allocator: Allocator) ![]u8 {
    var wire: std.ArrayList(u8) = .empty;
    errdefer wire.deinit(allocator);
    var buffer: [4096]u8 = undefined;
    while (wire.items.len < 64 * 1024) {
        const count = socket.read(&buffer) catch |err| switch (err) {
            error.ConnectionReset, error.ConnectionClosed => break,
            else => return err,
        };
        if (count == 0) break;
        try wire.appendSlice(allocator, buffer[0..count]);
    }
    return wire.toOwnedSlice(allocator);
}

fn expectStatus(wire: []const u8, status: []const u8) !void {
    const expected = try std.fmt.allocPrint(std.testing.allocator, "HTTP/1.1 {s}", .{status});
    defer std.testing.allocator.free(expected);
    if (!std.mem.startsWith(u8, wire, expected)) {
        std.debug.print("expected status {s}, received {d} bytes: {s}\n", .{ expected, wire.len, wire });
        return error.TestUnexpectedResult;
    }
}

fn requestWithDeclaredLength(allocator: Allocator, config: httpServer.Config, declared: usize, payload: []const u8) ![]u8 {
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
    return readResponse(&socket, allocator);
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
    const wire = try readResponse(&socket, allocator);
    defer allocator.free(wire);
    try expectStatus(wire, "200 OK");
    const expectedBody = try std.fmt.allocPrint(allocator, "{d}", .{bodyLength});
    defer allocator.free(expectedBody);
    try std.testing.expect(std.mem.endsWith(u8, wire, expectedBody));
}

test "HTTP/1 wire regression: content-length above server maxBody returns 413 above the parser default" {
    const allocator = std.testing.allocator;
    const mib = 1024 * 1024;
    const wire = try requestWithDeclaredLength(allocator, .{
        .host = "127.0.0.1",
        .port = 0,
        .maxBody = 128 * mib,
        .limits = .{ .maxConnections = 1, .workers = 1 },
        .signals = .{ .enabled = false },
    }, 128 * mib + 1, "");
    defer allocator.free(wire);
    try expectStatus(wire, "413 Payload Too Large");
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
    defer allocator.free(belowLimit);
    try expectStatus(belowLimit, "200 OK");
    try std.testing.expect(std.mem.endsWith(u8, belowLimit, "7"));
    const atLimit = try requestWithDeclaredLength(allocator, config, 8, "12345678");
    defer allocator.free(atLimit);
    try expectStatus(atLimit, "200 OK");
    try std.testing.expect(std.mem.endsWith(u8, atLimit, "8"));
    const overLimit = try requestWithDeclaredLength(allocator, config, 9, "");
    defer allocator.free(overLimit);
    try expectStatus(overLimit, "413 Payload Too Large");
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
    const wire = try readResponse(&socket, allocator);
    defer allocator.free(wire);
    try expectStatus(wire, "413 Payload Too Large");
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
    try socket.writeAll(
        "GET /first HTTP/1.1\r\nHost: x\r\nConnection: keep-alive\r\n\r\n" ++
            "GET /second HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
    );
    const wire = try readToEnd(&socket, allocator);
    defer allocator.free(wire);
    try std.testing.expectEqual(@as(usize, 2), std.mem.count(u8, wire, "HTTP/1.1 200 OK"));
    const firstBody = std.mem.indexOf(u8, wire, "/first") orelse return error.MissingFirstResponse;
    const secondStatus = std.mem.indexOfPos(u8, wire, firstBody + "/first".len, "HTTP/1.1 200 OK") orelse return error.MissingSecondResponse;
    const secondBody = std.mem.indexOfPos(u8, wire, secondStatus, "/second") orelse return error.MissingSecondResponse;
    try std.testing.expect(firstBody < secondStatus and secondStatus < secondBody);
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
    try fixture.server.router.post("/length", lengthHandler, .{});
    try fixture.start();
    var socket = try fixture.connect();
    defer socket.close();
    try socket.writeAll("POST /length HTTP/1.1\r\nHost: x\r\nContent-Length: 10\r\nConnection: close\r\n\r\nabc");
    socket.shutdownWrite();
    const wire = try readResponse(&socket, allocator);
    defer allocator.free(wire);
    try expectStatus(wire, "400 Bad Request");
}
