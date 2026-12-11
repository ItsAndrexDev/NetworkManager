#include "../NetworkManager.h"

#include <cstdint>
#include <iostream>
#include <mutex>
#include <string>

namespace
{
	constexpr NetworkManager::MessageId MSG_TEXT = 1;
	constexpr std::uint16_t SERVER_PORT = 9000;
}

int main()
{
	std::mutex ioMutex;

	NetworkManager::Server server;
	NetworkManager::ServerCallbacks callbacks;

	callbacks.onClientConnected = [&ioMutex](NetworkManager::PeerPtr peer)
	{
		std::lock_guard<std::mutex> lock(ioMutex);
		std::cout << "[Server] Client #" << peer->Id() << " connected.\n";
	};

	callbacks.onClientDisconnected = [&ioMutex](NetworkManager::PeerPtr peer)
	{
		std::lock_guard<std::mutex> lock(ioMutex);
		std::cout << "[Server] Client #" << peer->Id() << " disconnected.\n";
	};

	callbacks.onMessage = [&ioMutex](NetworkManager::PeerPtr peer, const NetworkManager::Message& message)
	{
		if (message.id == MSG_TEXT)
		{
			const std::string text = message.AsString();
			{
				std::lock_guard<std::mutex> lock(ioMutex);
				std::cout << "[Client #" << peer->Id() << "] " << text << "\n";
			}
			// Echo the message back to the sender.
			peer->SendString(MSG_TEXT, "Echo: " + text);
		}
	};

	callbacks.onError = [&ioMutex](const std::error_code& error)
	{
		std::lock_guard<std::mutex> lock(ioMutex);
		std::cerr << "[Server] Error: " << error.message() << "\n";
	};

	server.SetCallbacks(callbacks);

	if (!server.Start(SERVER_PORT))
	{
		std::cerr << "Failed to start server on port " << SERVER_PORT
			<< ": " << server.LastError().message() << "\n";
		return 1;
	}

	std::cout << "Echo server listening on port " << server.LocalPort() << ".\n";
	std::cout << "Press Enter to stop...\n";
	std::string dummy;
	std::getline(std::cin, dummy);

	server.Stop();
	return 0;
}
