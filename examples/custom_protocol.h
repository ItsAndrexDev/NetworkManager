#pragma once

#include "../NetworkManager.h"

#include <cstdint>
#include <string>
#include <vector>

namespace CustomProtocol
{
	constexpr std::uint16_t DEFAULT_PORT = 9001;

	enum MessageKind : NetworkManager::MessageId
	{
		MSG_CHAT_PACKET = 1,
		MSG_PING = 2,
		MSG_PONG = 3
	};

	// Variable-length struct using Writer/Reader instead of fixed char arrays.
	struct ChatPacket
	{
		std::uint32_t channelId = 0;
		std::string sender;
		std::string content;
		std::vector<std::string> tags;

		bool Serialize(NetworkManager::Writer& writer) const
		{
			if (!writer.Write(channelId) || !writer.Write(sender) || !writer.Write(content))
				return false;

			const auto tagCount = static_cast<std::uint32_t>(tags.size());
			if (!writer.Write(tagCount))
				return false;

			for (const auto& tag : tags)
			{
				if (!writer.Write(tag))
					return false;
			}
			return true;
		}

		bool Deserialize(NetworkManager::Reader& reader)
		{
			std::uint32_t tagCount = 0;
			if (!reader.Read(channelId)
				|| !reader.Read(sender)
				|| !reader.Read(content)
				|| !reader.Read(tagCount))
			{
				return false;
			}

			// Guard against unreasonably large allocations from untrusted peers.
			if (tagCount > 1024)
				return false;

			tags.clear();
			tags.reserve(tagCount);
			for (std::uint32_t i = 0; i < tagCount; ++i)
			{
				std::string tag;
				if (!reader.Read(tag))
					return false;
				tags.push_back(std::move(tag));
			}
			return true;
		}
	};
}
