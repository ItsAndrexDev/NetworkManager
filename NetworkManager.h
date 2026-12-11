#pragma once

//      ===============================     Place file next to asio.hpp      ===============================

// A small TCP wrapper built on standalone Asio (not Boost.Asio).
//
// Wire format: [4-byte big-endian frame length][4-byte big-endian message id][body].
// - "frame length" counts [4-byte message id] + [body], so its minimum valid value is 4.
// - Fixed-size trivially copyable objects are sent as raw bytes (watch struct alignment/padding
//   and endianness if communicating across different architectures).
// - std::string is length-prefixed when sent via Send(id, string) / Writer / Reader.
// - Custom variable-sized types define bool Serialize(Writer&) const and bool Deserialize(Reader&).
//
// Threading & lifetime notes:
// - Network callbacks normally run on the internal worker thread; shutdown/disconnect callbacks
//   may run on the caller thread if Stop()/Disconnect() is invoked directly.
// - Keep Server/Client instances alive until callbacks finish. Avoid calling Stop()/Disconnect()
//   from inside a callback unless you account for worker-thread self-join guards.

#include "asio.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <deque>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

namespace NetworkManager
{
	// Application-defined message kind, e.g. Login=1, Chat=2, Ping=3.
	using MessageId = std::uint32_t;
	// Monotonic identifier assigned to each accepted client connection on a Server.
	using ClientId = std::uint64_t;
	using Tcp = asio::ip::tcp;

	// Maximum user payload bytes allowed in a single message (excludes the 4-byte message id).
	constexpr std::size_t MaxMessageSize = 8u * 1024u * 1024u;

	// Sequential binary encoder for building variable-length message payloads.
	// Strings are encoded as [4-byte big-endian byte count][raw characters].
	class Writer
	{
	public:
		// Encodes a length-prefixed string into the output buffer.
		bool WriteString(std::string_view value)
		{
			if (value.size() > MaxMessageSize - 4)
				return false;

			const auto length = static_cast<std::uint32_t>(value.size());
			const std::uint8_t prefix[4] = {
				static_cast<std::uint8_t>((length >> 24) & 0xff),
				static_cast<std::uint8_t>((length >> 16) & 0xff),
				static_cast<std::uint8_t>((length >> 8) & 0xff),
				static_cast<std::uint8_t>(length & 0xff)
			};
			return WriteBytes(prefix, sizeof(prefix))
				&& WriteBytes(value.data(), value.size());
		}

		bool Write(const std::string& value) { return WriteString(value); }
		bool Write(std::string_view value) { return WriteString(value); }

		// Appends a trivially copyable value (numbers, enums, POD structs) as raw bytes.
		template <typename T,
			typename std::enable_if<std::is_trivially_copyable<T>::value, int>::type = 0>
		bool Write(const T& value)
		{
			static_assert(!std::is_pointer<T>::value,
				"Pointers cannot be sent as network fields.");
			return WriteBytes(&value, sizeof(T));
		}

		// Appends raw bytes while enforcing the per-message size cap and null-pointer safety.
		bool WriteBytes(const void* data, std::size_t size)
		{
			if (size > MaxMessageSize - bytes_.size() || (size != 0 && data == nullptr))
				return false;
			if (size == 0)
				return true;

			const auto* first = static_cast<const std::uint8_t*>(data);
			bytes_.insert(bytes_.end(), first, first + size);
			return true;
		}

		// Returns the serialized payload buffer accumulated so far.
		const std::vector<std::uint8_t>& Bytes() const noexcept { return bytes_; }

	private:
		std::vector<std::uint8_t> bytes_;
	};

	// Sequential binary decoder paired with Writer. Tracks a read cursor over a message body.
	class Reader
	{
	public:
		Reader(const std::uint8_t* data, std::size_t size)
			: data_(data), size_(size), position_(0)
		{
		}

		// Reads a 4-byte big-endian length prefix followed by that many string bytes.
		bool ReadString(std::string& value)
		{
			if (Remaining() < 4)
				return false;

			const auto* prefix = data_ + position_;
			const std::uint32_t length =
				(static_cast<std::uint32_t>(prefix[0]) << 24)
				| (static_cast<std::uint32_t>(prefix[1]) << 16)
				| (static_cast<std::uint32_t>(prefix[2]) << 8)
				| static_cast<std::uint32_t>(prefix[3]);
			position_ += 4;
			if (length > MaxMessageSize || length > Remaining())
				return false;

			value.assign(reinterpret_cast<const char*>(data_ + position_), length);
			position_ += length;
			return true;
		}

		bool Read(std::string& value) { return ReadString(value); }

		// Reads a trivially copyable value from the current cursor position.
		template <typename T,
			typename std::enable_if<std::is_trivially_copyable<T>::value, int>::type = 0>
		bool Read(T& value)
		{
			static_assert(!std::is_pointer<T>::value,
				"Pointers cannot be read from network fields.");
			if (sizeof(T) > Remaining())
				return false;
			std::memcpy(&value, data_ + position_, sizeof(T));
			position_ += sizeof(T);
			return true;
		}

		// Copies `size` raw bytes into `destination` and advances the cursor.
		bool ReadBytes(void* destination, std::size_t size)
		{
			if (size > Remaining() || (size != 0 && destination == nullptr))
				return false;
			if (size != 0)
				std::memcpy(destination, data_ + position_, size);
			position_ += size;
			return true;
		}

		// Bytes still unread before the end of the buffer.
		std::size_t Remaining() const noexcept { return size_ - position_; }
		// True once all bytes in the buffer have been consumed.
		bool AtEnd() const noexcept { return position_ == size_; }

	private:
		const std::uint8_t* data_;
		std::size_t size_;
		std::size_t position_;
	};

	struct Message;

	namespace detail
	{
		// Wire framing constants: 4-byte length prefix + 4-byte message id + payload.
		constexpr std::size_t FrameHeaderSize = 4;
		constexpr std::size_t MessageIdSize = 4;
		constexpr std::size_t MaxFrameSize = MaxMessageSize + MessageIdSize;

		// Decodes a big-endian 32-bit unsigned integer from 4 bytes.
		inline std::uint32_t DecodeUint32(const std::uint8_t* bytes)
		{
			return (static_cast<std::uint32_t>(bytes[0]) << 24)
				| (static_cast<std::uint32_t>(bytes[1]) << 16)
				| (static_cast<std::uint32_t>(bytes[2]) << 8)
				| static_cast<std::uint32_t>(bytes[3]);
		}

		// Encodes a 32-bit unsigned integer into 4 big-endian bytes.
		inline void EncodeUint32(std::uint32_t value, std::uint8_t* bytes)
		{
			bytes[0] = static_cast<std::uint8_t>((value >> 24) & 0xff);
			bytes[1] = static_cast<std::uint8_t>((value >> 16) & 0xff);
			bytes[2] = static_cast<std::uint8_t>((value >> 8) & 0xff);
			bytes[3] = static_cast<std::uint8_t>(value & 0xff);
		}

		// Treats clean closes, aborts, and resets as expected disconnects rather than hard errors.
		inline bool IsExpectedDisconnect(const std::error_code& error)
		{
			return !error
				|| error == asio::error::eof
				|| error == asio::error::operation_aborted
				|| error == asio::error::connection_aborted
				|| error == asio::error::connection_reset
				|| error == asio::error::broken_pipe;
		}

		// SFINAE trait detecting `bool T::Serialize(Writer&) const`.
		template <typename T, typename = void>
		struct HasSerialize : std::false_type {};

		template <typename T>
		struct HasSerialize<T, std::void_t<decltype(
			std::declval<const T&>().Serialize(std::declval<Writer&>()))>>
			: std::is_same<bool, decltype(
				std::declval<const T&>().Serialize(std::declval<Writer&>()))> {};

		// SFINAE trait detecting `bool T::Deserialize(Reader&)`.
		template <typename T, typename = void>
		struct HasDeserialize : std::false_type {};

		template <typename T>
		struct HasDeserialize<T, std::void_t<decltype(
			std::declval<T&>().Deserialize(std::declval<Reader&>()))>>
			: std::is_same<bool, decltype(
				std::declval<T&>().Deserialize(std::declval<Reader&>()))> {};

		// Serializes `value` into `bytes` based on type category (string, trivially copyable, or custom).
		template <typename T>
		bool Encode(const T& value, std::vector<std::uint8_t>& bytes)
		{
			using Value = typename std::decay<T>::type;
			if constexpr (std::is_same<Value, std::string>::value
				|| std::is_same<Value, std::string_view>::value)
			{
				Writer writer;
				if (!writer.Write(value))
					return false;
				bytes = writer.Bytes();
				return true;
			}
			else if constexpr (std::is_trivially_copyable<Value>::value)
			{
				static_assert(!std::is_pointer<Value>::value,
					"Pointers cannot be sent as network messages.");
				bytes.resize(sizeof(Value));
				std::memcpy(bytes.data(), &value, sizeof(Value));
				return true;
			}
			else
			{
				static_assert(HasSerialize<Value>::value,
					"Custom messages must provide bool Serialize(NetworkManager::Writer&) const.");
				Writer writer;
				if (!value.Serialize(writer))
					return false;
				bytes = writer.Bytes();
				return true;
			}
		}

		// Owns a single TCP socket and manages async framing, ordered writes, and clean teardown.
		// Kept alive across async handlers via std::enable_shared_from_this.
		class Connection : public std::enable_shared_from_this<Connection>
		{
		public:
			using MessageHandler = std::function<void(Message)>;
			using CloseHandler = std::function<void(const std::error_code&)>;

			explicit Connection(Tcp::socket socket)
				: socket_(std::move(socket)), open_(false), closeRequested_(false)
			{
			}

			// Registers message and close callbacks before calling Start().
			void SetHandlers(MessageHandler onMessage, CloseHandler onClose)
			{
				onMessage_ = std::move(onMessage);
				onClose_ = std::move(onClose);
			}

			// Marks the connection active and begins reading incoming frames.
			inline void Start();

			bool IsOpen() const noexcept
			{
				return open_.load() && !closeRequested_.load();
			}

			// Thread-safe close request: posts shutdown onto the socket's executor.
			bool RequestClose()
			{
				if (!open_.load())
					return false;
				bool expected = false;
				if (!closeRequested_.compare_exchange_strong(expected, true))
					return false;

				auto self = shared_from_this();
				asio::post(socket_.get_executor(), [self]()
					{
						self->CloseNow(asio::error::operation_aborted);
					});
				return true;
			}

			// Builds a complete wire frame and posts it onto the write queue for sequential sending.
			bool Send(MessageId id, const void* data, std::size_t size)
			{
				if (!IsOpen() || size > MaxMessageSize || (size != 0 && data == nullptr))
					return false;

				const auto frameSize = MessageIdSize + size;
				std::vector<std::uint8_t> frame(FrameHeaderSize + frameSize);
				EncodeUint32(static_cast<std::uint32_t>(frameSize), frame.data());
				EncodeUint32(id, frame.data() + FrameHeaderSize);
				if (size != 0)
					std::memcpy(frame.data() + FrameHeaderSize + MessageIdSize, data, size);

				auto self = shared_from_this();
				asio::post(socket_.get_executor(), [self, frame = std::move(frame)]() mutable
					{
						if (!self->open_.load())
							return;

						// Only start a new async_write if none is already in flight.
						const bool writeInProgress = !self->writeQueue_.empty();
						self->writeQueue_.push_back(std::move(frame));
						if (!writeInProgress)
							self->WriteNextFrame();
					});
				return true;
			}

			// Immediately closes the socket and clears queued writes (idempotent via atomic exchange).
			void CloseNow(const std::error_code& reason, bool notify = true)
			{
				if (!open_.exchange(false))
					return;

				std::error_code ignored;
				socket_.shutdown(Tcp::socket::shutdown_both, ignored);
				socket_.close(ignored);
				writeQueue_.clear();

				auto handler = onClose_;
				if (notify && handler)
					handler(reason);
			}

		private:
			// Reads the 4-byte frame length header, validates bounds, then reads the body.
			inline void ReadFrameLength();
			// Reads the full frame body (message id + payload) and dispatches onMessage_.
			inline void ReadFrameBody();

			// Writes frames one at a time from writeQueue_ to preserve message ordering.
			void WriteNextFrame()
			{
				if (!open_.load() || writeQueue_.empty())
					return;

				auto self = shared_from_this();
				asio::async_write(socket_, asio::buffer(writeQueue_.front()),
					[self](const std::error_code& error, std::size_t)
					{
						if (error)
						{
							self->CloseNow(error);
							return;
						}

						self->writeQueue_.pop_front();
						if (!self->writeQueue_.empty())
							self->WriteNextFrame();
					});
			}

			Tcp::socket socket_;
			std::atomic<bool> open_;
			std::atomic<bool> closeRequested_;
			std::array<std::uint8_t, FrameHeaderSize> frameLength_{};
			std::vector<std::uint8_t> frame_;
			std::deque<std::vector<std::uint8_t>> writeQueue_;
			MessageHandler onMessage_;
			CloseHandler onClose_;
		};
	}

	// Represents a single decoded incoming message (id + raw payload bytes).
	struct Message
	{
		MessageId id = 0;
		std::vector<std::uint8_t> body;

		// Interprets `body` directly as a string (intended for messages sent via SendString).
		inline std::string AsString() const;

		// Decodes `body` into `value`; requires all payload bytes to be consumed when reading
		// strings or custom types.
		template <typename T>
		bool TryRead(T& value) const
		{
			using Value = typename std::remove_cv<T>::type;
			static_assert(!std::is_pointer<Value>::value,
				"Pointers cannot be read from network messages.");

			if constexpr (std::is_trivially_copyable<Value>::value)
			{
				if (body.size() != sizeof(Value))
					return false;
				std::memcpy(&value, body.data(), sizeof(Value));
				return true;
			}
			else if constexpr (std::is_same<Value, std::string>::value)
			{
				Reader reader(body.data(), body.size());
				Value decoded;
				if (!reader.Read(decoded) || !reader.AtEnd())
					return false;
				value = std::move(decoded);
				return true;
			}
			else
			{
				static_assert(detail::HasDeserialize<Value>::value,
					"Custom messages must provide bool Deserialize(NetworkManager::Reader&).");
				static_assert(std::is_default_constructible<Value>::value,
					"Custom messages must be default constructible to read.");
				Value decoded{};
				Reader reader(body.data(), body.size());
				if (!decoded.Deserialize(reader) || !reader.AtEnd())
					return false;
				value = std::move(decoded);
				return true;
			}
		}

		// Convenience wrapper around TryRead returning std::nullopt on decode failure.
		template <typename T>
		std::optional<T> Read() const
		{
			T value{};
			if (!TryRead(value))
				return std::nullopt;
			return value;
		}
	};

	// Handle to a connected client on the server side. Safe to copy and pass across threads.
	class Peer
	{
	public:
		ClientId Id() const noexcept { return id_; }
		inline bool IsOpen() const noexcept;
		// Queues a local close. Returns false if this peer is already closed/closing.
		inline bool ClosePeer() const;

		// messageId identifies the application message kind. Returns true when the
		// message was accepted for queuing, not when delivered to the remote app.
		inline bool SendBytes(MessageId id, const void* data, std::size_t size) const;
		// Sends the whole message as raw string bytes; receive it with AsString().
		inline bool SendString(MessageId id, std::string_view value) const;

		// Serializes and sends a string, trivially copyable value, or custom serializable type.
		template <typename T>
		bool Send(MessageId id, const T& value) const
		{
			std::vector<std::uint8_t> bytes;
			return detail::Encode(value, bytes)
				&& SendBytes(id, bytes.data(), bytes.size());
		}

	private:
		friend class Server;
		Peer(ClientId id, std::shared_ptr<detail::Connection> connection)
			: id_(id), connection_(std::move(connection))
		{
		}

		ClientId id_;
		std::shared_ptr<detail::Connection> connection_;
	};

	using PeerPtr = std::shared_ptr<Peer>;

	// Event callbacks invoked by Server (typically on the worker thread).
	struct ServerCallbacks
	{
		std::function<void(PeerPtr)> onClientConnected;
		std::function<void(PeerPtr)> onClientDisconnected;
		std::function<void(PeerPtr, const Message&)> onMessage;
		std::function<void(const std::error_code&)> onError;
	};

	// Asynchronous TCP server managing an acceptor, worker thread, and active client peers.
	class Server
	{
	public:
		inline Server();
		inline ~Server();

		Server(const Server&) = delete;
		Server& operator=(const Server&) = delete;

		// Binds and listens immediately. Port 0 asks the OS to choose an available port.
		inline bool Start(std::uint16_t port, const std::string& address = "0.0.0.0");
		// Stops accepting, closes active connections, and joins the worker thread.
		inline void Stop();
		inline bool IsRunning() const noexcept;
		// Bound port number, or 0 when not listening.
		inline std::uint16_t LocalPort() const noexcept;
		// Most recent bind/accept/unexpected socket error recorded by the server.
		inline std::error_code LastError() const;

		inline void SetCallbacks(ServerCallbacks callbacks);
		// Returns a snapshot copy of currently tracked client peers.
		inline std::vector<PeerPtr> Clients() const;
		// Looks up a connected peer by ClientId, or returns null if not found.
		inline PeerPtr FindClient(ClientId id) const;

		// Convenience for broadcasting the same message to every connected client.
		inline void BroadcastBytes(MessageId id, const void* data, std::size_t size);
		inline void BroadcastString(MessageId id, std::string_view value);

		template <typename T>
		void Broadcast(MessageId id, const T& value)
		{
			std::vector<std::uint8_t> bytes;
			if (detail::Encode(value, bytes))
				BroadcastBytes(id, bytes.data(), bytes.size());
		}

	private:
		inline void AcceptNext();
		inline void OnPeerMessage(ClientId id, Message message);
		inline void OnPeerClosed(ClientId id, const std::error_code& error);
		inline void ReportError(const std::error_code& error);
		inline ServerCallbacks GetCallbacks() const;
		inline void SetLastError(const std::error_code& error);

		asio::io_context io_;
		Tcp::acceptor acceptor_;
		std::thread worker_;
		std::atomic<bool> running_;
		std::atomic<ClientId> nextClientId_;
		std::atomic<std::uint16_t> localPort_;
		mutable std::mutex clientsMutex_;
		std::vector<PeerPtr> clients_;
		mutable std::mutex callbacksMutex_;
		ServerCallbacks callbacks_;
		mutable std::mutex errorMutex_;
		std::error_code lastError_;
	};

	// Event callbacks invoked by Client (typically on the worker thread).
	struct ClientCallbacks
	{
		std::function<void()> onConnected;
		std::function<void()> onDisconnected;
		std::function<void(const Message&)> onMessage;
		std::function<void(const std::error_code&)> onError;
	};

	// Asynchronous TCP client that resolves/connects synchronously and runs I/O on a worker thread.
	class Client
	{
	public:
		inline Client();
		inline ~Client();

		Client(const Client&) = delete;
		Client& operator=(const Client&) = delete;

		// Resolves and connects before returning; receive handling then runs in a worker thread.
		inline bool Connect(const std::string& host, std::uint16_t port);
		// Stops the I/O loop, joins the worker thread, and closes the active connection.
		inline void Disconnect();
		inline bool IsConnected() const noexcept;
		inline std::error_code LastError() const;
		inline void SetCallbacks(ClientCallbacks callbacks);

		inline bool SendBytes(MessageId id, const void* data, std::size_t size) const;
		// Sends the whole message as raw string bytes; receive it with AsString().
		inline bool SendString(MessageId id, std::string_view value) const;

		// Serializes and sends a string, trivially copyable value, or custom serializable type.
		template <typename T>
		bool Send(MessageId id, const T& value) const
		{
			std::vector<std::uint8_t> bytes;
			return detail::Encode(value, bytes)
				&& SendBytes(id, bytes.data(), bytes.size());
		}

	private:
		inline ClientCallbacks GetCallbacks() const;
		inline void SetLastError(const std::error_code& error);

		asio::io_context io_;
		std::thread worker_;
		mutable std::mutex connectionMutex_;
		std::shared_ptr<detail::Connection> connection_;
		std::atomic<bool> connected_;
		mutable std::mutex callbacksMutex_;
		ClientCallbacks callbacks_;
		mutable std::mutex errorMutex_;
		std::error_code lastError_;
	};

	// --- Inline implementations ---

	namespace detail
	{
		inline void Connection::Start()
		{
			open_.store(true);
			ReadFrameLength();
		}

		inline void Connection::ReadFrameLength()
		{
			if (!open_.load())
				return;

			auto self = shared_from_this();
			asio::async_read(socket_, asio::buffer(frameLength_),
				[self](const std::error_code& error, std::size_t)
				{
					if (error)
					{
						self->CloseNow(error);
						return;
					}

					// Frame length covers MessageIdSize + payload; reject malformed or oversized sizes.
					const auto frameSize = DecodeUint32(self->frameLength_.data());
					if (frameSize < MessageIdSize || frameSize > MaxFrameSize)
					{
						self->CloseNow(std::make_error_code(std::errc::message_size));
						return;
					}

					self->frame_.resize(frameSize);
					self->ReadFrameBody();
				});
		}

		inline void Connection::ReadFrameBody()
		{
			auto self = shared_from_this();
			asio::async_read(socket_, asio::buffer(frame_),
				[self](const std::error_code& error, std::size_t)
				{
					if (error)
					{
						self->CloseNow(error);
						return;
					}

					Message message;
					message.id = DecodeUint32(self->frame_.data());
					message.body.assign(self->frame_.begin() + MessageIdSize, self->frame_.end());
					if (self->onMessage_)
						self->onMessage_(std::move(message));

					// Arm the next frame read after dispatching the current message.
					self->ReadFrameLength();
				});
		}
	}

	inline std::string Message::AsString() const
	{
		return std::string(body.begin(), body.end());
	}

	inline bool Peer::IsOpen() const noexcept
	{
		return connection_ && connection_->IsOpen();
	}

	inline bool Peer::ClosePeer() const
	{
		return connection_ && connection_->RequestClose();
	}

	inline bool Peer::SendBytes(MessageId id, const void* data, std::size_t size) const
	{
		return connection_ && connection_->Send(id, data, size);
	}

	inline bool Peer::SendString(MessageId id, std::string_view value) const
	{
		return SendBytes(id, value.data(), value.size());
	}

	inline Server::Server()
		: acceptor_(io_), running_(false), nextClientId_(1), localPort_(0)
	{
	}

	inline Server::~Server()
	{
		Stop();
	}

	inline bool Server::Start(std::uint16_t port, const std::string& address)
	{
		if (running_.load())
			return false;
		// Join any previous finished worker thread before restarting io_context.
		if (worker_.joinable())
		{
			if (worker_.get_id() == std::this_thread::get_id())
			{
				SetLastError(std::make_error_code(std::errc::operation_not_permitted));
				return false;
			}
			worker_.join();
		}

		io_.restart();
		std::error_code error;
		const auto ipAddress = asio::ip::make_address(address, error);
		if (error)
		{
			SetLastError(error);
			return false;
		}

		const Tcp::endpoint endpoint(ipAddress, port);
		acceptor_.open(endpoint.protocol(), error);
		if (!error)
			acceptor_.set_option(asio::socket_base::reuse_address(true), error);
		if (!error)
			acceptor_.bind(endpoint, error);
		if (!error)
			acceptor_.listen(asio::socket_base::max_listen_connections, error);
		if (error)
		{
			std::error_code ignored;
			acceptor_.close(ignored);
			SetLastError(error);
			return false;
		}

		localPort_.store(acceptor_.local_endpoint(error).port());
		if (error)
		{
			std::error_code ignored;
			acceptor_.close(ignored);
			localPort_.store(0);
			SetLastError(error);
			return false;
		}

		SetLastError({});
		running_.store(true);
		AcceptNext();
		try
		{
			worker_ = std::thread([this]() { io_.run(); });
		}
		catch (const std::system_error& threadError)
		{
			// Roll back listener and io_context state if spawning the worker thread fails.
			running_.store(false);
			std::error_code ignored;
			acceptor_.cancel(ignored);
			acceptor_.close(ignored);
			localPort_.store(0);
			SetLastError(threadError.code());
			io_.restart();
			while (io_.poll() != 0) {}
			io_.restart();
			return false;
		}
		return true;
	}

	inline void Server::Stop()
	{
		running_.store(false);
		// Avoid joining worker_ if Stop() is called from inside a callback on the worker thread.
		if (worker_.joinable() && worker_.get_id() == std::this_thread::get_id())
		{
			io_.stop();
			std::error_code ignored;
			acceptor_.cancel(ignored);
			acceptor_.close(ignored);
			for (const auto& peer : Clients())
				peer->connection_->CloseNow(asio::error::operation_aborted);
			localPort_.store(0);
			return;
		}

		io_.stop();
		if (worker_.joinable())
			worker_.join();

		std::error_code ignored;
		acceptor_.cancel(ignored);
		acceptor_.close(ignored);
		for (const auto& peer : Clients())
			peer->connection_->CloseNow(asio::error::operation_aborted);

		{
			std::lock_guard<std::mutex> lock(clientsMutex_);
			clients_.clear();
		}
		localPort_.store(0);
		// Drain any leftover handlers so restarting the server later starts with a clean queue.
		io_.restart();
		while (io_.poll() != 0) {}
		io_.restart();
	}

	inline bool Server::IsRunning() const noexcept
	{
		return running_.load();
	}

	inline std::uint16_t Server::LocalPort() const noexcept
	{
		return localPort_.load();
	}

	inline std::error_code Server::LastError() const
	{
		std::lock_guard<std::mutex> lock(errorMutex_);
		return lastError_;
	}

	inline void Server::SetCallbacks(ServerCallbacks callbacks)
	{
		std::lock_guard<std::mutex> lock(callbacksMutex_);
		callbacks_ = std::move(callbacks);
	}

	inline std::vector<PeerPtr> Server::Clients() const
	{
		std::lock_guard<std::mutex> lock(clientsMutex_);
		return clients_;
	}

	inline PeerPtr Server::FindClient(ClientId id) const
	{
		std::lock_guard<std::mutex> lock(clientsMutex_);
		auto found = std::find_if(clients_.begin(), clients_.end(),
			[id](const PeerPtr& peer) { return peer && peer->Id() == id; });
		return found == clients_.end() ? PeerPtr{} : *found;
	}

	inline void Server::BroadcastBytes(MessageId id, const void* data, std::size_t size)
	{
		for (const auto& peer : Clients())
			peer->SendBytes(id, data, size);
	}

	inline void Server::BroadcastString(MessageId id, std::string_view value)
	{
		BroadcastBytes(id, value.data(), value.size());
	}

	inline void Server::AcceptNext()
	{
		if (!running_.load())
			return;

		acceptor_.async_accept([this](const std::error_code& error, Tcp::socket socket)
			{
				if (error)
				{
					if (running_.load())
					{
						// Fatal accept error: shut down listener and active peers, then report.
						running_.store(false);
						localPort_.store(0);
						std::error_code ignored;
						acceptor_.close(ignored);
						for (const auto& peer : Clients())
							peer->connection_->CloseNow(asio::error::operation_aborted);
						ReportError(error);
					}
					return;
				}

				if (!running_.load())
					return;

				const auto id = nextClientId_.fetch_add(1);
				auto connection = std::make_shared<detail::Connection>(std::move(socket));
				auto peer = PeerPtr(new Peer(id, connection));
				connection->SetHandlers(
					[this, id](Message message) { OnPeerMessage(id, std::move(message)); },
					[this, id](const std::error_code& closeError) { OnPeerClosed(id, closeError); });
				{
					std::lock_guard<std::mutex> lock(clientsMutex_);
					clients_.push_back(peer);
				}
				connection->Start();

				auto callbacks = GetCallbacks();
				if (callbacks.onClientConnected)
					callbacks.onClientConnected(peer);

				// Queue the next accept only after registering and starting the current peer.
				AcceptNext();
			});
	}

	inline void Server::OnPeerMessage(ClientId id, Message message)
	{
		auto peer = FindClient(id);
		if (!peer)
			return;
		auto callbacks = GetCallbacks();
		if (callbacks.onMessage)
			callbacks.onMessage(std::move(peer), message);
	}

	inline void Server::OnPeerClosed(ClientId id, const std::error_code& error)
	{
		PeerPtr peer;
		{
			std::lock_guard<std::mutex> lock(clientsMutex_);
			auto found = std::find_if(clients_.begin(), clients_.end(),
				[id](const PeerPtr& item) { return item && item->Id() == id; });
			if (found != clients_.end())
			{
				peer = *found;
				clients_.erase(found);
			}
		}

		auto callbacks = GetCallbacks();
		if (peer && callbacks.onClientDisconnected)
			callbacks.onClientDisconnected(std::move(peer));
		if (error && !detail::IsExpectedDisconnect(error))
			ReportError(error);
	}

	inline void Server::ReportError(const std::error_code& error)
	{
		SetLastError(error);
		auto callbacks = GetCallbacks();
		if (callbacks.onError)
			callbacks.onError(error);
	}

	inline ServerCallbacks Server::GetCallbacks() const
	{
		std::lock_guard<std::mutex> lock(callbacksMutex_);
		return callbacks_;
	}

	inline void Server::SetLastError(const std::error_code& error)
	{
		std::lock_guard<std::mutex> lock(errorMutex_);
		lastError_ = error;
	}

	inline Client::Client()
		: connected_(false)
	{
	}

	inline Client::~Client()
	{
		Disconnect();
	}

	inline bool Client::Connect(const std::string& host, std::uint16_t port)
	{
		if (worker_.joinable() && worker_.get_id() == std::this_thread::get_id())
		{
			SetLastError(std::make_error_code(std::errc::operation_not_permitted));
			return false;
		}
		if (connected_.load() || worker_.joinable())
			Disconnect();

		io_.restart();
		Tcp::socket socket(io_);
		Tcp::resolver resolver(io_);
		std::error_code error;
		auto endpoints = resolver.resolve(host, std::to_string(port), error);
		if (!error)
			asio::connect(socket, endpoints, error);
		if (error)
		{
			SetLastError(error);
			auto callbacks = GetCallbacks();
			if (callbacks.onError)
				callbacks.onError(error);
			return false;
		}

		auto connection = std::make_shared<detail::Connection>(std::move(socket));
		connection->SetHandlers(
			[this](Message message)
			{
				auto callbacks = GetCallbacks();
				if (callbacks.onMessage)
					callbacks.onMessage(message);
			},
			[this](const std::error_code& closeError)
			{
				connected_.store(false);
				auto callbacks = GetCallbacks();
				const bool unexpectedError = closeError && !detail::IsExpectedDisconnect(closeError);
				if (unexpectedError)
					SetLastError(closeError);
				if (callbacks.onDisconnected)
					callbacks.onDisconnected();
				if (unexpectedError)
				{
					if (callbacks.onError)
						callbacks.onError(closeError);
				}
			});
		{
			std::lock_guard<std::mutex> lock(connectionMutex_);
			connection_ = connection;
		}
		connection->Start();
		connected_.store(true);
		SetLastError({});
		auto callbacks = GetCallbacks();
		// Defer onConnected until io_.run() starts on the worker thread.
		if (callbacks.onConnected)
			asio::post(io_, [this]()
				{
					auto currentCallbacks = GetCallbacks();
					if (connected_.load() && currentCallbacks.onConnected)
						currentCallbacks.onConnected();
				});

		try
		{
			worker_ = std::thread([this]() { io_.run(); });
		}
		catch (const std::system_error& threadError)
		{
			// Clean up the connection without firing disconnect callbacks if thread creation fails.
			connected_.store(false);
			connection->CloseNow(threadError.code(), false);
			SetLastError(threadError.code());
			{
				std::lock_guard<std::mutex> lock(connectionMutex_);
				if (connection_ == connection)
					connection_.reset();
			}
			io_.restart();
			while (io_.poll() != 0) {}
			io_.restart();
			return false;
		}
		return true;
	}

	inline void Client::Disconnect()
	{
		std::shared_ptr<detail::Connection> connection;
		{
			std::lock_guard<std::mutex> lock(connectionMutex_);
			connection = connection_;
		}

		// Avoid joining worker_ if Disconnect() is called from inside a client callback.
		if (worker_.joinable() && worker_.get_id() == std::this_thread::get_id())
		{
			if (connection)
				connection->CloseNow(asio::error::operation_aborted);
			connected_.store(false);
			return;
		}

		io_.stop();
		if (worker_.joinable())
			worker_.join();

		connected_.store(false);
		{
			std::lock_guard<std::mutex> lock(connectionMutex_);
			if (connection_ == connection)
				connection_.reset();
		}
		io_.restart();
		while (io_.poll() != 0) {}
		io_.restart();
		if (connection)
			connection->CloseNow(asio::error::operation_aborted);
	}

	inline bool Client::IsConnected() const noexcept
	{
		return connected_.load();
	}

	inline std::error_code Client::LastError() const
	{
		std::lock_guard<std::mutex> lock(errorMutex_);
		return lastError_;
	}

	inline void Client::SetCallbacks(ClientCallbacks callbacks)
	{
		std::lock_guard<std::mutex> lock(callbacksMutex_);
		callbacks_ = std::move(callbacks);
	}

	inline bool Client::SendBytes(MessageId id, const void* data, std::size_t size) const
	{
		if (!connected_.load())
			return false;
		std::shared_ptr<detail::Connection> connection;
		{
			std::lock_guard<std::mutex> lock(connectionMutex_);
			connection = connection_;
		}
		return connection && connection->Send(id, data, size);
	}

	inline bool Client::SendString(MessageId id, std::string_view value) const
	{
		return SendBytes(id, value.data(), value.size());
	}

	inline ClientCallbacks Client::GetCallbacks() const
	{
		std::lock_guard<std::mutex> lock(callbacksMutex_);
		return callbacks_;
	}

	inline void Client::SetLastError(const std::error_code& error)
	{
		std::lock_guard<std::mutex> lock(errorMutex_);
		lastError_ = error;
	}
}