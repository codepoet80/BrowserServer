/* @@@LICENSE
*
*      Copyright (c) 2012 Hewlett-Packard Development Company, L.P.
*
* Licensed under the Apache License, Version 2.0 (the "License");
* you may not use this file except in compliance with the License.
* You may obtain a copy of the License at
*
* http://www.apache.org/licenses/LICENSE-2.0
*
* Unless required by applicable law or agreed to in writing, software
* distributed under the License is distributed on an "AS IS" BASIS,
* WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
* See the License for the specific language governing permissions and
* limitations under the License.
*
LICENSE@@@ */

#include <assert.h>
#include <string.h>
#include <stdlib.h>
#include <stdio.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <errno.h>
#include <fcntl.h>
#include <unistd.h>
#include <stdlib.h>
#include <string.h>
#include <byteswap.h>
#include <sys/socket.h>
#include <sys/un.h>

#include "YapDefs.h"
#include "YapPacket.h"
#include "YapServer.h"
#include "YapProxy.h"

static const int kMaxConnectTries = 50;
/// Delay between message-socket connect attempts. 50 x 20ms gives the client ~1s to call listen().
static const int kConnectRetryDelayUs = 20 * 1000;

gboolean YapProxyIoFunction(GIOChannel* channel, GIOCondition condition, void* data);

YapProxy::Message::Message( const char* hdr, const uint8_t* data, int dataLen ) : data(NULL)
{
    ::memcpy(this->hdr, hdr, sizeof(this->hdr));
    this->data = new uint8_t[dataLen];
    if (this->data != NULL) {
        ::memcpy(this->data, data, dataLen);
    }
    len = dataLen;
}

YapProxy::Message::~Message()
{
    delete [] data;
}

/**
 * Constructor.
 *
 * @param server The Yap server.
 * @param cmdSocketFd The command socket file descriptor. Can be -1 if there is no command socket.
 * @param The path to the message socket. If NULL then outbound messages will be recorded and
 *            sent later once connected.
 */
YapProxy::YapProxy(YapServer* server, int cmdSocketFd, char* msgSocketPath, char* msgSocketPostfix)
    : m_server(server)
    , m_cmdSocketFd(cmdSocketFd)
    , m_msgSocketFd(-1)
    , m_msgSocketPostfix(0)
    , m_privData(0)
    , m_cmdBuffer(0)
    , m_cmdBufCap(0)
    , m_replyBuffer(0)
    , m_msgBuffer(0)
    , m_ioChannel(0)
    , m_ioSource(0)
    , m_teardownSource(0)
    , m_msgPeerGone(false)
    , m_inSyncMode(false)
    , m_terminate(false)
    , m_packetCommand(0)
    , m_packetReply(0)
    , m_packetMessage(0)
{
    if (msgSocketPostfix) {

        int length = strlen(msgSocketPostfix);

        if (length > 0) {

            m_msgSocketPostfix = new char[length + 1];
            strncpy(m_msgSocketPostfix, msgSocketPostfix, length);
            m_msgSocketPostfix[length] = '\0';
        }
    }

    // Receive buffer starts small and grows on demand (see ioFunction). Write packets own their own
    // growable buffers, so m_replyBuffer/m_msgBuffer are no longer allocated.
    m_cmdBuffer   = (uint8_t*) malloc(kInitMsgLen);
    m_cmdBufCap   = kInitMsgLen;

    m_packetCommand = new YapPacket(m_cmdBuffer, 0);
    m_packetReply   = new YapPacket();
    m_packetMessage = new YapPacket();

    GMainContext* mainCtxt = g_main_loop_get_context(m_server->mainLoop());

    if (m_cmdSocketFd != -1) {
        m_ioChannel = g_io_channel_unix_new(m_cmdSocketFd);
        m_ioSource  = g_io_create_watch(m_ioChannel, (GIOCondition) (G_IO_IN | G_IO_HUP));

        g_source_set_callback(m_ioSource, (GSourceFunc) YapProxyIoFunction, this, NULL);
        g_source_attach(m_ioSource, mainCtxt);
        g_source_set_priority(m_ioSource, G_PRIORITY_HIGH);
    }

    if (msgSocketPath) {
        struct sockaddr_un socketAddr = {0};
        socketAddr.sun_family = AF_LOCAL;
        if (strlen(msgSocketPath) < sizeof(socketAddr.sun_path)) {
            ::strncpy(socketAddr.sun_path, msgSocketPath, sizeof(socketAddr.sun_path));
            socketAddr.sun_path[sizeof(socketAddr.sun_path)-1] = '\0';
        }
        else {
            fprintf(stderr, "Socket path length too long\n");
            return;
        }
        m_msgSocketFd = ::socket(PF_LOCAL, SOCK_STREAM, 0);

        fprintf(stderr, "Connecting to browser-adapter (client) socket: %s ...\n", msgSocketPath);

        int connectTryCount = 0;
        bool connected = false;
        while (connectTryCount < kMaxConnectTries) {

            if (::connect(m_msgSocketFd, (struct sockaddr*) &socketAddr, SUN_LEN(&socketAddr)) == 0) {
                connected = true;
                break;
            }

            /* ECONNREFUSED/ENOENT are the interesting ones here and used to fall straight through to
             * the give-up branch. The client creates its message socket and calls listen() a moment
             * after it connects to our command socket, so the server can easily get here first: the
             * path exists (or doesn't yet) but nothing is accepting, which is exactly ECONNREFUSED /
             * ENOENT. Treating that as fatal on the first attempt loses the race and leaves the page
             * permanently unable to send messages.
             *
             * The old loop also had no delay at all, so its five tries were spent within a few
             * microseconds - far too fast to let the peer finish listening. Back off between tries. */
            if (errno == EAGAIN || errno == EINTR || errno == ETIMEDOUT
                || errno == ECONNREFUSED || errno == ENOENT) {

                if (++connectTryCount >= kMaxConnectTries)
                    break;

                fprintf(stderr, "Retrying connect (%d/%d). Error was: %s\n",
                        connectTryCount, kMaxConnectTries, strerror(errno));

                /* A stream unix socket cannot be re-connected after a failed connect() on some
                 * kernels, so use a fresh fd for each attempt. */
                ::close(m_msgSocketFd);
                m_msgSocketFd = ::socket(PF_LOCAL, SOCK_STREAM, 0);
                if (m_msgSocketFd == -1)
                    break;

                ::usleep(kConnectRetryDelayUs);
                continue;
            }

            break;
        }

        if (!connected) {
            fprintf(stderr, "Failed to connect to client's msg socket. Messages will not work\n");
            if (m_msgSocketFd != -1)
                ::close(m_msgSocketFd);
            m_msgSocketFd = -1;

            /* Do not keep a proxy that can never talk to its client. It used to survive here and
             * silently swallow every outbound message for the life of the page, which looked exactly
             * like a healthy-but-dead browser. Drop it instead so the client can connect again.
             * clientConnected() has not run yet - the teardown is deferred to an idle callback, so it
             * fires after the server has finished registering this proxy. */
            m_msgPeerGone = true;
            scheduleTeardown();
        }
        else {
            fprintf(stderr, "Connected to client socket\n");
        }
    }
}

YapProxy::~YapProxy()
{
    delete[] m_msgSocketPostfix;   // allocated with new char[length+1] — must be delete[]
    m_msgSocketPostfix = 0;

    if (m_ioSource) {
        g_source_destroy(m_ioSource);
    }
    /* If a deferred teardown was scheduled but the command socket detached us first, cancel it -
     * otherwise the idle callback would fire on a freed proxy. teardownIdleCb clears this pointer
     * before deleting, so a teardown already in progress will not destroy its own source. */
    if (m_teardownSource) {
        g_source_destroy(m_teardownSource);
        m_teardownSource = 0;
    }
    if (m_ioChannel) {
        g_io_channel_shutdown(m_ioChannel, TRUE, NULL);
        g_io_channel_unref(m_ioChannel);
    }

    if (m_cmdBuffer)
        free(m_cmdBuffer);   // malloc/realloc'd

    delete m_packetCommand;
    delete m_packetReply;
    delete m_packetMessage;

    if (m_msgSocketFd != -1)
        ::close(m_msgSocketFd);

    if (m_cmdSocketFd != -1)
        ::close(m_cmdSocketFd);

    while (!m_queuedMessages.empty()) {
        delete m_queuedMessages.front();
        m_queuedMessages.pop();
    }
}

bool YapProxy::isRecordProxy() const
{
    return m_msgSocketFd == -1;
}

/**
 * Transfer the queued messages from the source proxy to this proxy sending them
 * out.
 */
void YapProxy::transferQueuedMessage(YapProxy* srcProxy)
{
    while (!srcProxy->m_queuedMessages.empty()) {
        Message* message = srcProxy->m_queuedMessages.front();
        srcProxy->m_queuedMessages.pop();

        if (message) {
            bool sent = writeSocket(m_msgSocketFd, message->hdr, sizeof(message->hdr));
            if (sent)
                sent = writeSocket(m_msgSocketFd, (char*)message->data, message->len);

            delete message;

            if (!sent) {
                fprintf(stderr, "Error sending queued message");
            }
        }
    }
}

void YapProxy::setPrivateData(void* priv)
{
    m_privData = priv;
}

void* YapProxy::privateData() const
{
    return m_privData;
}

YapPacket* YapProxy::packetMessage()
{
    m_packetMessage->reset();
    return m_packetMessage;
}

void YapProxy::setTerminate()
{
    m_terminate = true;
}

void YapProxy::sendMessage()
{
    char pktHeader[4];
    int  pktLen = m_packetMessage->length();

    if (pktLen == 0) {
        fprintf(stderr, "Message is empty\n");
        return;
    }

    // 24-bit little-endian length in bytes 0..2, flags 0 in byte 3.
    pktHeader[0] = (char)( pktLen        & 0xFF);
    pktHeader[1] = (char)((pktLen >> 8)  & 0xFF);
    pktHeader[2] = (char)((pktLen >> 16) & 0xFF);
    pktHeader[3] = 0;

    if (m_msgSocketFd != -1) {
        bool sent = writeSocket(m_msgSocketFd, pktHeader, 4);
        if (sent) {
            sent = writeSocket(m_msgSocketFd, (char*) m_packetMessage->buffer(), pktLen);
        }
        if (!sent) {
            int err = errno;
            fprintf(stderr, "ERROR sending message, errno=%d (%s).\n", err, strerror(err));

            /* A failed write to the message socket used to be logged and then ignored. That left the
             * proxy alive but permanently mute: the client was gone, yet every message the server
             * produced from then on was written to a dead fd and dropped. From the outside the engine
             * looked perfectly healthy - process up, page object alive, memory flat - while the
             * browser was a no-op until the whole engine was restarted.
             *
             * The command socket already handles this correctly (`goto Detached` -> clientDisconnected
             * + delete), so mirror that for the message socket. EPIPE/ECONNRESET/ENOTCONN on a unix
             * socket mean the peer is gone for good; there is nothing to retry.
             *
             * The teardown must be deferred: sendMessage() is called from deep inside command
             * handling, so deleting the proxy here would return into freed memory. Schedule it on the
             * server's main context instead and let the current call stack unwind first. */
            if (err == EPIPE || err == ECONNRESET || err == ENOTCONN || err == EBADF) {
                fprintf(stderr, "YAP: message peer is gone; detaching proxy\n");
                ::close(m_msgSocketFd);
                m_msgSocketFd = -1;
                m_msgPeerGone = true;
                scheduleTeardown();
            }
        }
    }
    else if (!m_msgPeerGone) {
        // Save this message for later and send if socket is opened.
        m_queuedMessages.push(new Message(pktHeader, m_packetMessage->buffer(), pktLen));
    }
    // else: peer already hung up - drop the message rather than queue it for a client that
    // will never read it (the queue is only drained on connect, so it would grow without bound).
}

gboolean YapProxy::teardownIdleCb(gpointer data)
{
    YapProxy* proxy = static_cast<YapProxy*>(data);

    // Clear first: the source is being dispatched, so the destructor must not destroy it.
    proxy->m_teardownSource = 0;

    proxy->m_server->clientDisconnected(proxy);
    delete proxy;

    return FALSE;
}

void YapProxy::scheduleTeardown()
{
    if (m_teardownSource)
        return;

    m_teardownSource = g_idle_source_new();
    g_source_set_callback(m_teardownSource, (GSourceFunc) YapProxy::teardownIdleCb, this, NULL);
    g_source_attach(m_teardownSource, g_main_loop_get_context(m_server->mainLoop()));
}

void YapProxy::ioFunction(GIOChannel* channel, GIOCondition condition)
{
    char     pktHeader[4] = { 0, 0, 0, 0 };
    uint32_t pktLen    = 0;
    uint8_t  pktFlags  = 0;

    if (condition & G_IO_HUP)
        goto Detached;

    // Get the packet header
    if (!readSocket(m_cmdSocketFd, pktHeader, 4)) {
        fprintf(stderr, "YAP: Failed to read packet header\n");
        goto Detached;
    }
    // 24-bit little-endian length in bytes 0..2, flags in byte 3.
    pktLen   = (uint32_t)(uint8_t)pktHeader[0] | ((uint32_t)(uint8_t)pktHeader[1] << 8) | ((uint32_t)(uint8_t)pktHeader[2] << 16);
    pktFlags = (pktHeader[3]);
    if (pktLen > (uint32_t)kMaxMsgLen) {
        fprintf(stderr, "YAP: Invalid message length %u > %d\n", pktLen, kMaxMsgLen);
        goto Detached;
    }

    // Grow the receive buffer if this packet is bigger than the current allocation.
    if ((int)pktLen > m_cmdBufCap) {
        uint8_t* nb = (uint8_t*) realloc(m_cmdBuffer, pktLen);
        if (!nb) {
            fprintf(stderr, "YAP: OOM growing command buffer to %u\n", pktLen);
            goto Detached;
        }
        m_cmdBuffer = nb;
        m_cmdBufCap = (int) pktLen;
        m_packetCommand->setReadBuffer(m_cmdBuffer, pktLen);
    }

    // Get the packet data
    if (!readSocket(m_cmdSocketFd, (char*) m_cmdBuffer, pktLen)) {
        fprintf(stderr, "YAP: Failed to read packet data of length: %d\n", pktLen);
        goto Detached;
    }

    m_inSyncMode = pktFlags & kPacketFlagSyncMask;

    if (m_inSyncMode) {
        m_packetCommand->reset();
        m_packetCommand->setReadTotalLength(pktLen);
        m_packetReply->reset();

        m_server->handleSyncCommand(this, m_packetCommand, m_packetReply);

        pktLen = m_packetReply->length();
        pktHeader[0] = (char)( pktLen        & 0xFF);
        pktHeader[1] = (char)((pktLen >> 8)  & 0xFF);
        pktHeader[2] = (char)((pktLen >> 16) & 0xFF);
        pktHeader[3] = 0;

        if (!writeSocket(m_cmdSocketFd, pktHeader, 4)) {
            goto Detached;
        }

        if (m_packetReply->length() > 0) {
            if (!writeSocket(m_cmdSocketFd, (char*) m_packetReply->buffer(), m_packetReply->length())) {
                goto Detached;
            }
        }

        m_packetCommand->reset();
        m_packetCommand->setReadTotalLength(0);
        m_packetReply->reset();
    }
    else {
        m_packetCommand->reset();
        m_packetCommand->setReadTotalLength(pktLen);

        m_server->handleAsyncCommand(this, m_packetCommand);

        m_packetCommand->reset();
        m_packetCommand->setReadTotalLength(0);
    }

    m_inSyncMode = false;

    if (m_terminate) {
        goto Detached;
    }

    return;

 Detached:

    m_server->clientDisconnected(this);
    delete this;
}

bool YapProxy::readSocket(int fd, char* buf, int len)
{
    int index = 0;

    while (len > 0) {
        int count = ::read(fd, &buf[index], len);
        if (count <= 0) {
            if (errno == EAGAIN || errno == EINTR)
                continue;
            else {
                fprintf(stderr, "Failed to read from socket. Error: %d, %s\n", errno, strerror(errno));
                return false;
            }
        }

        index  += count;
        len    -= count;
    }

    return true;
}

bool YapProxy::writeSocket(int fd, char* buf, int len)
{
    int index = 0;

    while (len > 0) {
        int count = ::write(fd, &buf[index], len);
        if (count <= 0) {
            if (errno == EAGAIN || errno == EINTR)
                continue;
            else {
                fprintf(stderr, "Failed to write to socket. Error: %d, %s\n", errno, strerror(errno));
                return false;
            }
        }

        index  += count;
        len    -= count;
    }

    return true;
}

gboolean YapProxyIoFunction(GIOChannel* channel, GIOCondition condition, void* data)
{
    YapProxy* proxy = static_cast<YapProxy*>(data);
    proxy->ioFunction(channel, condition);
    return TRUE;
}

bool YapProxy::connected() const
{
    return (m_msgSocketFd >= 0);
}

int YapProxy::messageSocketFd() const
{
    return m_msgSocketFd;
}

int YapProxy::commandSocketFd() const
{
    return m_cmdSocketFd;
}

int YapProxy::serverSocketFd() const
{
    return m_server->serverSocketFd();
}
