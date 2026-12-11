# NetworkManager

A lightweight, single-header C++17 TCP networking wrapper built on **standalone Asio** (`asio.hpp`, not Boost.Asio). It handles message framing, ordered asynchronous writes, client/server lifecycle, and type-safe serialization for trivially copyable structs, strings, raw bytes, and custom variable-length packets.

---

## Features

- **Single-header drop-in** (`NetworkManager.h`) — just place it next to `asio.hpp`.
- **Length-prefixed TCP framing** — automatically splits/reassembles stream chunks into discrete `Message` objects (`[4B frame length][4B message id][body]`).
- **Four ways to send data**:
  1. Raw strings (`SendString` / `AsString`)
  2. Length-prefixed `std::string` / `std::string_view` (`Send` / `TryRead`)
  3. Trivially copyable structs & primitives (`Send` / `TryRead` / `Read`)
  4. Custom variable-length types via `Writer` & `Reader` (`Serialize` / `Deserialize`)
  5. Raw byte buffers (`SendBytes` / `message.body`)
- **Thread-safe send queuing** — concurrent `Send()` / `Broadcast()` calls are queued per connection via `asio::post` so frames never interleave on the wire.
- **Safety bounds** — caps message payloads at `MaxMessageSize` (8 MiB), rejects malformed frame sizes, and blocks sending pointer types at compile time.

---

## Requirements & Setup

- **C++17** or newer (`if constexpr`, `std::string_view`, `std::optional`, `std::void_t`)
- **Standalone Asio** (`asio.hpp` in the same directory as `NetworkManager.h` or on your include path)

> **Note:** Standalone Asio expects `asio.hpp` directly (not `<boost/asio.hpp>`). If your Asio headers live in a separate folder (for example `third_party/asio/include`), pass `-Ithird_party/asio/include` (and `-DASIO_STANDALONE` if required by your Asio package).

### Compiling the Examples

From the repository root, pointing `-I` to your standalone Asio include directory:

**Windows (MSVC Developer Command Prompt):**
```bat
cl /std:c++17 /EHsc /I. /Ipath\to\asio\include examples\echo_server.cpp /Fe:echo_server.exe
cl /std:c++17 /EHsc /I. /Ipath\to\asio\include examples\echo_client.cpp /Fe:echo_client.exe
```

**Windows (Clang / MinGW-w64):**
```bash
clang++ -std=c++17 -I. -Ipath/to/asio/include examples/echo_server.cpp -lws2_32 -lmswsock -o echo_server.exe
clang++ -std=c++17 -I. -Ipath/to/asio/include examples/echo_client.cpp -lws2_32 -lmswsock -o echo_client.exe
```

**Linux / macOS:**
```bash
g++ -std=c++17 -I. -Ipath/to/asio/include examples/echo_server.cpp -lpthread -o echo_server
g++ -std=c++17 -I. -Ipath/to/asio/include examples/echo_client.cpp -lpthread -o echo_client
```

---

## Wire Format

Every TCP message is framed on the wire as:

```text
+-----------------------+-----------------------+-----------------------------+
| Frame Length (4B BE)  | Message ID (4B BE)    | Payload Body (0..8 MiB)     |
+-----------------------+-----------------------+-----------------------------+
|<--------------------- Frame Length bytes -------------------->|
```

- **Frame Length**: 4-byte big-endian `uint32_t` equal to `4 + body.size()`. Minimum valid value is `4`; maximum is `MaxMessageSize + 4` (`8 MiB + 4`). Connections sending invalid lengths are closed with `std::errc::message_size`.
- **Message ID**: 4-byte big-endian `uint32_t` (`NetworkManager::MessageId`) used by your application to distinguish packet types.
- **Payload Body**: Raw bytes, raw struct bytes, length-prefixed string, or `Writer`-encoded binary fields.

---

## Quick Start

### Minimal Server

```cpp
#include "NetworkManager.h"
#include <iostream>

int main() {
    NetworkManager::Server server;
    NetworkManager::ServerCallbacks cb;

    cb.onClientConnected = [](NetworkManager::PeerPtr peer) {
        std::cout << "Client #" << peer->Id() << " connected\n";
    };

    cb.onMessage = [](NetworkManager::PeerPtr peer, const NetworkManager::Message& msg) {
        if (msg.id == 1) {
            peer->SendString(1, "Echo: " + msg.AsString());
        }
    };

    server.SetCallbacks(cb);
    if (!server.Start(9000)) {
        std::cerr << "Start failed: " << server.LastError().message() << "\n";
        return 1;
    }

    std::cin.get();
    server.Stop();
}
```

### Minimal Client

```cpp
#include "NetworkManager.h"
#include <iostream>

int main() {
    NetworkManager::Client client;
    NetworkManager::ClientCallbacks cb;

    cb.onMessage = [](const NetworkManager::Message& msg) {
        if (msg.id == 1) {
            std::cout << "Received: " << msg.AsString() << "\n";
        }
    };

    client.SetCallbacks(cb);
    if (!client.Connect("127.0.0.1", 9000)) {
        std::cerr << "Connect failed: " << client.LastError().message() << "\n";
        return 1;
    }

    client.SendString(1, "Hello, server!");
    std::cin.get();
    client.Disconnect();
}
```

---

## Sending & Receiving Data

Choose the encoding method that fits your data, and **always pair the matching send and read methods**:

| Data Type | Send Method | Receive / Decode Method | Wire Encoding |
| :--- | :--- | :--- | :--- |
| **Raw text** | `SendString(id, sv)` / `BroadcastString(id, sv)` | `msg.AsString()` | Raw UTF-8/ASCII bytes (no inner length prefix) |
| **`std::string` / `string_view`** | `Send(id, str)` / `Broadcast(id, str)` | `msg.TryRead(str)` or `msg.Read<std::string>()` | `[4B BE length][raw bytes]` |
| **POD struct / scalar / enum** | `Send(id, obj)` / `Broadcast(id, obj)` | `msg.TryRead(obj)` or `msg.Read<T>()` | `sizeof(T)` raw bytes (`memcpy`) |
| **Custom dynamic struct** | `Send(id, obj)` / `Broadcast(id, obj)` | `msg.TryRead(obj)` or `msg.Read<T>()` | `Serialize(Writer&)` / `Deserialize(Reader&)` |
| **Raw byte buffer** | `SendBytes(id, ptr, len)` / `BroadcastBytes(...)` | `msg.body` (`std::vector<uint8_t>`) | Unmodified bytes |

> **Important:** Do **not** mix `SendString()` with `TryRead<std::string>()`. `SendString()` omits the 4-byte string length prefix inside `body` because the frame length already bounds the message; use `msg.AsString()` for `SendString()`, and `TryRead<std::string>()` for `Send(id, std::string)`.

### 1. Trivially Copyable Structs (Fixed-Size)

Ideal for simple, fixed-size packets (keep fields free of pointers, `std::string`, or `std::vector`):

```cpp
struct MessageObject {
    uint32_t type;
    char sender[32];
    char content[1024];
    uint32_t color;
};

// Send
MessageObject out{}; // Zero-initialize to avoid leaking uninitialized padding bytes
out.type = 1;
client.Send(1, out);

// Receive
MessageObject in{};
if (msg.TryRead(in)) {
    // body.size() == sizeof(MessageObject) succeeded
}
```

**Notes on raw struct sending:**
- `TryRead<T>` succeeds only when `msg.body.size() == sizeof(T)`.
- Keep compiler, struct packing/alignment, and CPU endianness consistent on both sides when sending raw structs.
- Always treat incoming `char[]` buffers as untrusted and ensure null-termination before passing to C-string functions.

### 2. Custom Variable-Length Types (`Writer` & `Reader`)

To send `std::string`, `std::vector`, or mixed dynamic fields without fixed-size buffers, implement `Serialize` and `Deserialize` on a default-constructible type:

```cpp
struct ChatPacket {
    uint32_t channelId = 0;
    std::string sender;
    std::string content;

    bool Serialize(NetworkManager::Writer& w) const {
        return w.Write(channelId) && w.Write(sender) && w.Write(content);
    }

    bool Deserialize(NetworkManager::Reader& r) {
        return r.Read(channelId) && r.Read(sender) && r.Read(content);
    }
};

// Send
client.Send(1, packet);

// Receive (TryRead also verifies reader.AtEnd() is true)
if (auto packet = msg.Read<ChatPacket>()) {
    // Use *packet
}
```

---

## API Overview

### `NetworkManager::Server`
- `bool Start(uint16_t port, const std::string& address = "0.0.0.0")` — Binds and starts accepting connections on a background worker thread. Pass `0` for `port` to let the OS choose an available ephemeral port (query via `LocalPort()`).
- `void Stop()` — Stops accepting, closes active connections, joins the worker thread, and drains `io_context`.
- `bool IsRunning() const noexcept`
- `uint16_t LocalPort() const noexcept` — Bound port, or `0` when stopped.
- `std::error_code LastError() const`
- `void SetCallbacks(ServerCallbacks callbacks)`
- `std::vector<PeerPtr> Clients() const` — Returns a thread-safe snapshot copy of connected peers.
- `PeerPtr FindClient(ClientId id) const` — Looks up a peer by ID (returns `nullptr` if disconnected).
- `void BroadcastBytes(MessageId id, const void* data, size_t size)`
- `void BroadcastString(MessageId id, std::string_view value)`
- `template <typename T> void Broadcast(MessageId id, const T& value)`

### `NetworkManager::Peer` (`PeerPtr = std::shared_ptr<Peer>`)
Thread-safe handle representing a single connected client on the server:
- `ClientId Id() const noexcept` — Monotonic ID starting at `1`.
- `bool IsOpen() const noexcept`
- `bool ClosePeer() const` — Requests an asynchronous close of this peer.
- `bool SendBytes(MessageId id, const void* data, size_t size) const`
- `bool SendString(MessageId id, std::string_view value) const`
- `template <typename T> bool Send(MessageId id, const T& value) const`

### `NetworkManager::Client`
- `bool Connect(const std::string& host, uint16_t port)` — Resolves and connects **synchronously** before returning; starts the worker thread and posts `onConnected` onto the I/O loop.
- `void Disconnect()` — Stops the I/O loop, joins the worker thread, and closes the socket.
- `bool IsConnected() const noexcept`
- `std::error_code LastError() const`
- `void SetCallbacks(ClientCallbacks callbacks)`
- `bool SendBytes(MessageId id, const void* data, size_t size) const`
- `bool SendString(MessageId id, std::string_view value) const`
- `template <typename T> bool Send(MessageId id, const T& value) const`

### Callbacks
- **`ServerCallbacks`**:
  - `onClientConnected(PeerPtr)`
  - `onClientDisconnected(PeerPtr)`
  - `onMessage(PeerPtr, const Message&)`
  - `onError(const std::error_code&)`
- **`ClientCallbacks`**:
  - `onConnected()`
  - `onDisconnected()`
  - `onMessage(const Message&)`
  - `onError(const std::error_code&)`

Expected socket closes (`eof`, `operation_aborted`, `connection_aborted`, `connection_reset`, `broken_pipe`) trigger disconnect callbacks without triggering `onError`.

---

## Threading & Lifetime Notes

1. **Callbacks run on the worker thread:** `onMessage`, `onClientConnected`, `onClientDisconnected`, `onConnected`, `onDisconnected`, and async `onError` run on the internal `io_.run()` thread. If you push messages into a `std::vector` for a UI/game loop or write to `std::cout`, protect that shared state with a `std::mutex`.
2. **`Send()` is asynchronous queuing:** `Send*()` and `Broadcast*()` return `true` when the frame is accepted into the connection's write queue, not when the remote peer receives it.
3. **Avoid stopping from inside callbacks:** Call `Server::Stop()` and `Client::Disconnect()` from outside callback functions when shutting down. Keep `Server`/`Client` alive until shutdown finishes.

---

## Included Examples

All examples in [`examples/`](examples/) are dependency-free console applications (no GUI required):

1. **Simple Echo (`SendString` / `AsString`)**
   - [`examples/echo_server.cpp`](examples/echo_server.cpp) — Accepts clients, prints incoming strings, and echoes them back.
   - [`examples/echo_client.cpp`](examples/echo_client.cpp) — Connects to `127.0.0.1:9000` and sends lines typed in the terminal.

2. **Struct Chat (`Send` / `Broadcast` / `TryRead` with POD struct)**
   - [`examples/chat_protocol.h`](examples/chat_protocol.h) — Shared `MessageType`, `Color`, and `MessageObject` struct (`char sender[32]`, `char content[1024]`).
   - [`examples/struct_chat_server.cpp`](examples/struct_chat_server.cpp) — Broadcasts join/leave notices, relays client `MessageObject` structs to other peers, and broadcasts server chat from stdin.
   - [`examples/struct_chat_client.cpp`](examples/struct_chat_client.cpp) — Prompts for a username and sends/receives `MessageObject` structs over the console.

3. **Custom Variable-Length Serialization (`Writer` / `Reader`)**
   - [`examples/custom_protocol.h`](examples/custom_protocol.h) — Defines a `ChatPacket` with `std::string` and `std::vector<std::string>` using `Serialize` / `Deserialize`, plus `MSG_PING` / `MSG_PONG` IDs.
   - [`examples/custom_packet_server.cpp`](examples/custom_packet_server.cpp) — Decodes `ChatPacket` with `msg.Read<T>()` and replies to pings.
   - [`examples/custom_packet_client.cpp`](examples/custom_packet_client.cpp) — Sends dynamic `ChatPacket` objects and `/ping` sequence numbers.
