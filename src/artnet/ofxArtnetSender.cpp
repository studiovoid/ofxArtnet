#include "ofxArtnetSender.h"

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <mutex>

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
			out << data << "\n";
			out.flush();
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
		waitForThread(true);
	}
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
	while (isThreadRunning())
	{
		ofSleepMillis(interval);
		std::unique_lock<std::mutex> lock(mutex);
		for(auto& m : _messages) sendData(m);
		_messages.clear();
	}
}

//ref protocols
//https://art-net.org.uk/structure/streaming-packets/artdmx-packet-definition/


void ofxArtnetSender::sendArtnet(const ofxArtnetMessage& message)
{
	if (bThreadEnabled)
	{
		std::unique_lock<std::mutex> lock(mutex);
		_messages.push_back( message );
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
	createProtocolHeader(data, message.getSequence());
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
