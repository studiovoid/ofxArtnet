#pragma once
#include <condition_variable>
#include "ofxArtnetProtocol.h"
#include "ofxArtnetMessage.h"

class ofxArtnetSender : public ofxArtnetProtocol, public ofThread
{
public:
	ofxArtnetSender();
	ofxArtnetSender(const ofxArtnetSender& origin);

	~ofxArtnetSender();
    void setup(const std::string& ipAdress, const std::uint16_t port = 6454);

	// The thread sends each message as soon as it's queued; fps is kept for
	// compatibility but no longer sets the pace (the app's send rate does).
	inline void enableThread(const float fps)
	{
		bThreadEnabled = true;
		framerate = fps;
		interval = 1000.0 / framerate;
		startThread();
	}

	inline void disableThread()
	{
		bThreadEnabled = false;
	}
	
	inline void setFps(const float fps) {
		if (bThreadEnabled) {
			framerate = fps;
			interval = 1000.0 / framerate;
		}
	}

	void sendArtnet(const ofxArtnetMessage& message);
	
protected:
	bool bThreadEnabled = false;
	void threadedFunction();

	std::string targetIp;
	short targetPort;
	float framerate = 40;
	float interval = 25;

    std::vector<ofxArtnetMessage> _messages;
	std::condition_variable _wake;   // the thread sends as soon as a message is queued
	void createBuffer(const ofxArtnetMessage& message, std::vector<unsigned char>& data);
	void sendData(const ofxArtnetMessage& message);
};

