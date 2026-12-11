#pragma once

#include "../NetworkManager.h"

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <string_view>

namespace ChatProtocol
{
	constexpr NetworkManager::MessageId MSG_OBJECT = 1;
	constexpr std::uint16_t DEFAULT_PORT = 9000;

	enum MessageType : std::uint32_t
	{
		CHAT_MESSAGE = 1,
		PLAYER_JOINED = 2,
		PLAYER_LEFT = 3
	};

	enum Color : std::uint32_t
	{
		RED = 0,
		GREEN = 1,
		BLUE = 2
	};

	// Trivially copyable fixed-size struct sent directly as raw bytes.
	struct MessageObject
	{
		MessageType type;
		char sender[32];
		char content[1024];
		Color textColor;
	};

	static_assert(std::is_trivially_copyable<MessageObject>::value,
		"MessageObject must remain trivially copyable.");

	inline void CopyCString(char* dst, std::size_t dstSize, std::string_view src)
	{
		if (dstSize == 0)
			return;
		const std::size_t count = std::min(src.size(), dstSize - 1);
		if (count != 0)
			std::memcpy(dst, src.data(), count);
		dst[count] = '\0';
	}

	inline MessageObject MakeMessage(
		MessageType type,
		std::string_view sender,
		std::string_view content,
		Color color)
	{
		MessageObject msg{}; // Zero-init avoids sending uninitialized padding bytes.
		msg.type = type;
		CopyCString(msg.sender, sizeof(msg.sender), sender);
		CopyCString(msg.content, sizeof(msg.content), content);
		msg.textColor = color;
		return msg;
	}

	inline const char* ColorName(Color color)
	{
		switch (color)
		{
		case RED:   return "RED";
		case GREEN: return "GREEN";
		case BLUE:  return "BLUE";
		default:    return "UNKNOWN";
		}
	}

	inline const char* TypeTag(MessageType type)
	{
		switch (type)
		{
		case CHAT_MESSAGE:  return "CHAT";
		case PLAYER_JOINED: return "JOIN";
		case PLAYER_LEFT:   return "LEFT";
		default:            return "MSG";
		}
	}

	inline void PrintMessage(const MessageObject& msg)
	{
		// Ensure null-termination even if a peer sent malformed bytes.
		char safeSender[sizeof(msg.sender)]{};
		char safeContent[sizeof(msg.content)]{};
		std::memcpy(safeSender, msg.sender, sizeof(safeSender) - 1);
		std::memcpy(safeContent, msg.content, sizeof(safeContent) - 1);

		std::cout << "[" << TypeTag(msg.type) << " | " << ColorName(msg.textColor) << "] "
			<< safeSender << ": " << safeContent << "\n";
	}
}
