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

	NetworkManager::Client client;
	NetworkManager::ClientCallbacks callbacks;

	callbacks.onConnected = [&ioMutex]()
	{
		std::lock_guard<std::mutex> lock(ioMutex);
		std::cout << "[Client] Connected to server.\n";
	};

	callbacks.onDisconnected = [&ioMutex]()
	{
		std::lock_guard<std::mutex> lock(ioMutex);
		std::cout << "[Client] Disconnected from server.\n";
	};

	callbacks.onMessage = [&ioMutex](const NetworkManager::Message& message)
	{
		if (message.id == MSG_TEXT)
		{
			std::lock_guard<std::mutex> lock(ioMutex);
			std::cout << "[Server] " << message.AsString() << "\n";
		}
	};

	callbacks.onError = [&ioMutex](const std::error_code& error)
	{
		std::lock_guard<std::mutex> lock(ioMutex);
		std::cerr << "[Client] Error: " << error.message() << "\n";
	};

	client.SetCallbacks(callbacks);

	if (!client.Connect("127.0.0.1", SERVER_PORT))
	{
		std::cerr << "Failed to connect: " << client.LastError().message() << "\n";
		return 1;
	}

	std::cout << "Type messages to send (or /quit to exit):\n";
	std::string line;
	while (client.IsConnected() && std::getline(std::cin, line))
	{
		if (line == "/quit")
			break;

		if (!line.empty())
			client.SendString(MSG_TEXT, line);
	}

	client.Disconnect();
	return 0;
}
