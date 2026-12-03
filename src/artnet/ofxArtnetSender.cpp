#include "ofxArtnetSender.h"

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <mutex>
#include <thread>

// --- Recorder (Void) ----------------------------------------------------------
// Off unless the app is started with the environment variable
//   VOID_ARTNET_RECORD=<file>          (optional VOID_ARTNET_RECORD_SECONDS, default 10)
// Then every packet sent (by any sender, threaded or not) is written to that
// file for that many seconds, one line each:
//   <ms since the first packet> <target ip> <universe> <sequence> <length> <data as hex>
// Used to compare what PixelGate sends before and after a change.
namespace
{
	struct ArtnetRecorder
	{
		std::mutex mutex;
		std::ofstream out;
		bool on = false;
		bool started = false;
		double seconds = 10.0;
		std::chrono::steady_clock::time_point t0;

		ArtnetRecorder()
		{
#ifdef _MSC_VER
#pragma warning(suppress: 4996)
#endif
			const char* path = std::getenv("VOID_ARTNET_RECORD");
			if (!path || !*path) return;
#ifdef _MSC_VER
#pragma warning(suppress: 4996)
#endif
			const char* secs = std::getenv("VOID_ARTNET_RECORD_SECONDS");
			if (secs && *secs) seconds = std::atof(secs);
			out.open(path, std::ios::out | std::ios::trunc);
			on = out.is_open();
			if (on) out << "# void artnet recording v1: ms ip universe sequence length data\n";
		}

		void record(const std::string& ip, const std::vector<unsigned char>& buffer, int universe, int headerLength)
		{
			std::lock_guard<std::mutex> lock(mutex);
			if (!on) return;
			auto now = std::chrono::steady_clock::now();
			if (!started) { t0 = now; started = true; }
			double ms = std::chrono::duration<double, std::milli>(now - t0).count();
			if (ms > seconds * 1000.0) { on = false; out.close(); return; }
			char head[96];
			int length = (int)buffer.size() - headerLength;
			std::snprintf(head, sizeof(head), "%.1f %s %d %d %d ", ms, ip.c_str(), universe, (int)buffer[12], length);
			out << head;
			static const char* hex = "0123456789abcdef";
			std::string data;
			data.reserve(length * 2);
			for (size_t i = headerLength; i < buffer.size(); i++) { data += hex[buffer[i] >> 4]; data += hex[buffer[i] & 15]; }
			out << data << "\n";   // buffered: flushing every line slowed the senders down
		}
	};

	ArtnetRecorder& artnetRecorder()
	{
		static ArtnetRecorder recorder;
		return recorder;
	}
}



ofxArtnetSender::ofxArtnetSender()
{
}

ofxArtnetSender::ofxArtnetSender(const ofxArtnetSender& origin)
{
	udp.Create();
	udp.Connect(targetIp.c_str(), targetPort);
}


ofxArtnetSender::~ofxArtnetSender()
{
	if (isThreadRunning())
	{
		stopThread();
		_wake.notify_all();
		waitForThread(false);
	}
	// Send what's still queued (e.g. the black frame an app sends on exit):
	// the thread is stopped above, so it would otherwise be dropped
	for (auto& m : _messages) sendData(m);
	udp.Close();
	_messages.clear();

}

void ofxArtnetSender::setup(const std::string& ipAddress, const uint16_t port)
{
	this->targetIp = ipAddress;
	this->targetPort = port;
	udp.Create();
	udp.Connect(ipAddress.c_str(), port);
}


void ofxArtnetSender::threadedFunction()
{
	// Wakes as soon as a message is queued and sends it, outside the lock, so
	// the app never waits for the network and every frame goes out once, when
	// the app sent it. (It used to sleep a fixed interval and then send
	// everything queued: frames went out late, in bursts, or twice.)
	std::vector<ofxArtnetMessage> sending;
	while (isThreadRunning())
	{
		{
			std::unique_lock<std::mutex> lock(mutex);
			_wake.wait_for(lock, std::chrono::milliseconds(100), [this] { return !_messages.empty() || !isThreadRunning(); });
			sending.swap(_messages);
		}
		for (auto& m : sending) sendData(m);
		sending.clear();
	}
}

//ref protocols
//https://art-net.org.uk/structure/streaming-packets/artdmx-packet-definition/


void ofxArtnetSender::sendArtnet(const ofxArtnetMessage& message)
{
	if (bThreadEnabled)
	{
		// Queued for the thread, which sends at once. If the thread hasn't got
		// to a universe yet when a newer frame for it arrives, only the newest
		// is sent (never a stale frame after a new one).
		{
			std::unique_lock<std::mutex> lock(mutex);
			bool replaced = false;
			for (auto& m : _messages)
			{
				if (m.getPortAddress() == message.getPortAddress()) { m = message; replaced = true; break; }
			}
			if (!replaced) _messages.push_back( message );
		}
		_wake.notify_one();
	}
	else
	{
		//_dataÇçÏê¨ÇµÇƒsend
		sendData(message);
	}
}

void ofxArtnetSender::createBuffer(const ofxArtnetMessage& message, std::vector<unsigned char>& data)
{
	int datasize = message.getSize();
	allocateArtnetBuffer(data, datasize);
	// Sequence 0 = sequencing disabled (Art-Net). The sequence number was
	// never initialised, so packets carried random numbers, which receivers
	// may use to drop frames as "out of order"; senders here make a new
	// message every frame, so a running number would mean nothing anyway.
	createProtocolHeader(data, 0);
	//universe
	data[HEADER_LENGTH - 4] = (message.getPortAddress() & 0xff);
	data[HEADER_LENGTH - 3] = (message.getPortAddress() >> 8);

	//datasize
	data[HEADER_LENGTH - 2] = (datasize >> 8);
	data[HEADER_LENGTH - 1] = (datasize & 0xff);
	memcpy(&data[HEADER_LENGTH], message._data.data(), message.getSize());
}

void ofxArtnetSender::sendData(const ofxArtnetMessage& message)
{
	int datasize = message.getSize();
	if (datasize > 0)
	{
		std::vector<unsigned char> artnetBuff;
		createBuffer(message, artnetBuff);
		udp.Send((const char *)artnetBuff.data(), artnetBuff.size());
		auto& recorder = artnetRecorder();
		if (recorder.on) recorder.record(targetIp, artnetBuff, (int)message.getPortAddress(), HEADER_LENGTH);
	}
}
