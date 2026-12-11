#include "custom_protocol.h"

#include <cstdint>
#include <iostream>
#include <mutex>
#include <string>

int main()
{
	std::string username;
	std::cout << "Enter your name: ";
	std::getline(std::cin, username);
	if (username.empty())
		username = "Player";

	std::mutex ioMutex;

	NetworkManager::Client client;
	NetworkManager::ClientCallbacks callbacks;

	callbacks.onConnected = [&ioMutex]()
	{
		std::lock_guard<std::mutex> lock(ioMutex);
		std::cout << "[Client] Connected.\n";
	};

	callbacks.onDisconnected = [&ioMutex]()
	{
		std::lock_guard<std::mutex> lock(ioMutex);
		std::cout << "[Client] Disconnected.\n";
	};

	callbacks.onMessage = [&ioMutex](const NetworkManager::Message& message)
	{
		switch (message.id)
		{
		case CustomProtocol::MSG_CHAT_PACKET:
		{
			if (auto packet = message.Read<CustomProtocol::ChatPacket>())
			{
				std::lock_guard<std::mutex> lock(ioMutex);
				std::cout << "[Channel " << packet->channelId << "] "
					<< packet->sender << ": " << packet->content;
				if (!packet->tags.empty())
				{
					std::cout << " [tags:";
					for (const auto& tag : packet->tags)
						std::cout << " #" << tag;
					std::cout << "]";
				}
				std::cout << "\n";
			}
			break;
		}
		case CustomProtocol::MSG_PONG:
		{
			if (auto seq = message.Read<std::uint64_t>())
			{
				std::lock_guard<std::mutex> lock(ioMutex);
				std::cout << "[Pong] seq=" << *seq << "\n";
			}
			break;
		}
		default:
			break;
		}
	};

	callbacks.onError = [&ioMutex](const std::error_code& error)
	{
		std::lock_guard<std::mutex> lock(ioMutex);
		std::cerr << "[Client] Error: " << error.message() << "\n";
	};

	client.SetCallbacks(callbacks);

	if (!client.Connect("127.0.0.1", CustomProtocol::DEFAULT_PORT))
	{
		std::cerr << "Failed to connect: " << client.LastError().message() << "\n";
		return 1;
	}

	std::cout << "Commands: /ping, /quit, or type a message to send a ChatPacket.\n";
	std::uint64_t pingSeq = 1;
	std::string line;

	while (client.IsConnected() && std::getline(std::cin, line))
	{
		if (line == "/quit")
			break;

		if (line == "/ping")
		{
			client.Send(CustomProtocol::MSG_PING, pingSeq++);
			continue;
		}

		if (!line.empty())
		{
			CustomProtocol::ChatPacket packet;
			packet.channelId = 1;
			packet.sender = username;
			packet.content = line;
			packet.tags = { "general", "cpp17" };

			client.Send(CustomProtocol::MSG_CHAT_PACKET, packet);
		}
	}

	client.Disconnect();
	return 0;
}
