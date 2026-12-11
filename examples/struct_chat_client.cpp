#include "chat_protocol.h"

#include <iostream>
#include <mutex>
#include <string>

int main()
{
	std::string username;
	std::cout << "Enter your name: ";
	std::getline(std::cin, username);
	if (username.empty())
		username = "Client";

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
		if (message.id != ChatProtocol::MSG_OBJECT)
			return;

		ChatProtocol::MessageObject incoming{};
		if (message.TryRead(incoming))
		{
			std::lock_guard<std::mutex> lock(ioMutex);
			ChatProtocol::PrintMessage(incoming);
		}
		else
		{
			std::lock_guard<std::mutex> lock(ioMutex);
			std::cerr << "[Client] Failed to read MessageObject.\n";
		}
	};

	callbacks.onError = [&ioMutex](const std::error_code& error)
	{
		std::lock_guard<std::mutex> lock(ioMutex);
		std::cerr << "[Client] Error: " << error.message() << "\n";
	};

	client.SetCallbacks(callbacks);

	if (!client.Connect("127.0.0.1", ChatProtocol::DEFAULT_PORT))
	{
		std::cerr << "Failed to connect: " << client.LastError().message() << "\n";
		return 1;
	}

	std::cout << "Type a message and press Enter (or /quit to exit):\n";
	std::string line;
	while (client.IsConnected() && std::getline(std::cin, line))
	{
		if (line == "/quit")
			break;

		if (!line.empty())
		{
			const auto msg = ChatProtocol::MakeMessage(
				ChatProtocol::CHAT_MESSAGE, username, line, ChatProtocol::GREEN);

			if (!client.Send(ChatProtocol::MSG_OBJECT, msg))
			{
				std::lock_guard<std::mutex> lock(ioMutex);
				std::cerr << "[Client] Failed to queue message.\n";
			}
		}
	}

	client.Disconnect();
	return 0;
}
