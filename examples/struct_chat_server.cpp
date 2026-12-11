#include "chat_protocol.h"

#include <iostream>
#include <mutex>
#include <string>

int main()
{
	std::mutex ioMutex;

	NetworkManager::Server server;
	NetworkManager::ServerCallbacks callbacks;

	callbacks.onClientConnected = [&server, &ioMutex](NetworkManager::PeerPtr peer)
	{
		{
			std::lock_guard<std::mutex> lock(ioMutex);
			std::cout << "[Server] Client #" << peer->Id() << " connected. "
				<< "Total clients: " << server.Clients().size() << "\n";
		}

		const auto notice = ChatProtocol::MakeMessage(
			ChatProtocol::PLAYER_JOINED,
			"Server",
			"Client #" + std::to_string(peer->Id()) + " joined.",
			ChatProtocol::BLUE);
		server.Broadcast(ChatProtocol::MSG_OBJECT, notice);
	};

	callbacks.onClientDisconnected = [&server, &ioMutex](NetworkManager::PeerPtr peer)
	{
		{
			std::lock_guard<std::mutex> lock(ioMutex);
			std::cout << "[Server] Client #" << peer->Id() << " disconnected. "
				<< "Total clients: " << server.Clients().size() << "\n";
		}

		const auto notice = ChatProtocol::MakeMessage(
			ChatProtocol::PLAYER_LEFT,
			"Server",
			"Client #" + std::to_string(peer->Id()) + " left.",
			ChatProtocol::BLUE);
		server.Broadcast(ChatProtocol::MSG_OBJECT, notice);
	};

	callbacks.onMessage = [&server, &ioMutex](NetworkManager::PeerPtr peer, const NetworkManager::Message& message)
	{
		if (message.id != ChatProtocol::MSG_OBJECT)
			return;

		ChatProtocol::MessageObject received{};
		if (!message.TryRead(received))
		{
			std::lock_guard<std::mutex> lock(ioMutex);
			std::cerr << "[Server] Failed to read MessageObject from client #" << peer->Id() << "\n";
			return;
		}

		{
			std::lock_guard<std::mutex> lock(ioMutex);
			ChatProtocol::PrintMessage(received);
		}

		// Relay the struct to all other connected clients.
		for (const auto& client : server.Clients())
		{
			if (client && client->Id() != peer->Id())
				client->Send(ChatProtocol::MSG_OBJECT, received);
		}
	};

	callbacks.onError = [&ioMutex](const std::error_code& error)
	{
		std::lock_guard<std::mutex> lock(ioMutex);
		std::cerr << "[Server] Error: " << error.message() << "\n";
	};

	server.SetCallbacks(callbacks);

	if (!server.Start(ChatProtocol::DEFAULT_PORT))
	{
		std::cerr << "Failed to start server: " << server.LastError().message() << "\n";
		return 1;
	}

	std::cout << "Struct chat server running on port " << server.LocalPort() << ".\n";
	std::cout << "Type a message to broadcast, /clients for count, or /quit to stop.\n";

	std::string line;
	while (server.IsRunning() && std::getline(std::cin, line))
	{
		if (line == "/quit")
			break;

		if (line == "/clients")
		{
			std::lock_guard<std::mutex> lock(ioMutex);
			std::cout << "Connected clients: " << server.Clients().size() << "\n";
			continue;
		}

		if (!line.empty())
		{
			const auto msg = ChatProtocol::MakeMessage(
				ChatProtocol::CHAT_MESSAGE, "Server", line, ChatProtocol::RED);
			server.Broadcast(ChatProtocol::MSG_OBJECT, msg);

			std::lock_guard<std::mutex> lock(ioMutex);
			ChatProtocol::PrintMessage(msg);
		}
	}

	server.Stop();
	return 0;
}
