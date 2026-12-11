#include "custom_protocol.h"

#include <cstdint>
#include <iostream>
#include <mutex>
#include <string>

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

	callbacks.onMessage = [&server, &ioMutex](NetworkManager::PeerPtr peer, const NetworkManager::Message& message)
	{
		switch (message.id)
		{
		case CustomProtocol::MSG_CHAT_PACKET:
		{
			auto packet = message.Read<CustomProtocol::ChatPacket>();
			if (!packet)
			{
				std::lock_guard<std::mutex> lock(ioMutex);
				std::cerr << "[Server] Invalid ChatPacket from client #" << peer->Id() << "\n";
				return;
			}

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

			server.Broadcast(CustomProtocol::MSG_CHAT_PACKET, *packet);
			break;
		}
		case CustomProtocol::MSG_PING:
		{
			if (auto seq = message.Read<std::uint64_t>())
				peer->Send(CustomProtocol::MSG_PONG, *seq);
			break;
		}
		default:
			break;
		}
	};

	callbacks.onError = [&ioMutex](const std::error_code& error)
	{
		std::lock_guard<std::mutex> lock(ioMutex);
		std::cerr << "[Server] Error: " << error.message() << "\n";
	};

	server.SetCallbacks(callbacks);

	if (!server.Start(CustomProtocol::DEFAULT_PORT))
	{
		std::cerr << "Failed to start server: " << server.LastError().message() << "\n";
		return 1;
	}

	std::cout << "Custom packet server listening on port " << server.LocalPort() << ".\n";
	std::cout << "Press Enter to stop...\n";
	std::string dummy;
	std::getline(std::cin, dummy);

	server.Stop();
	return 0;
}
