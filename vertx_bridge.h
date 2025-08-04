#pragma once
#include <string>
#include <functional>
#include "json.hpp"

using namespace std;
using namespace nlohmann;

struct VertxEventBusClient {
    VertxEventBusClient(const string& host, int port);
    ~VertxEventBusClient();

    void stop();

    void run();

    bool isConnected() const;

    bool publish(
        const string& address, json body, json headers = json::object()
    );

    bool send(
        const string& address, json body, json headers = json::object()
    );

    bool fail(
        const string& address, int failureCode, string message
    );

    bool request(
        const string& address,
        const function<void(json message)>& handler,
        json body, json headers = json::object(), int timeout = 30000
    );

    bool consume(
        const string& address,
        const function<void(json message)>& handler
    );

    bool unregister(const string& address);

private:
    class Impl;
    Impl* impl_;
};
