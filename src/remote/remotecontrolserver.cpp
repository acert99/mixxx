#include "remote/remotecontrolserver.h"

#include <QElapsedTimer>
#include <QFileInfo>
#include <QHostAddress>
#include <QJsonArray>
#include <QJsonDocument>
#include <QJsonParseError>
#include <QSqlError>
#include <QSqlQuery>
#include <QTcpServer>
#include <QTcpSocket>
#include <QTimer>
#include <QVariant>
#include <algorithm>
#include <cmath>
#include <limits>
#include <map>
#include <memory>
#include <utility>

#include "control/controlobject.h"
#include "control/controlproxy.h"
#include "library/autodj/autodjprocessor.h"
#include "library/dao/playlistdao.h"
#include "library/dao/trackschema.h"
#include "library/library.h"
#include "library/trackcollection.h"
#include "library/trackcollectionmanager.h"
#include "mixer/basetrackplayer.h"
#include "mixer/playermanager.h"
#include "moc_remotecontrolserver.cpp"
#include "track/keys.h"
#include "track/track.h"
#include "track/trackid.h"
#include "track/trackref.h"
#include "util/assert.h"
#include "util/logger.h"

namespace {

const mixxx::Logger kLogger("RemoteControlServer");

const QString kConfigGroup = QStringLiteral("[RemoteControl]");
constexpr int kDefaultPort = 7766;
constexpr int kMaxConnections = 8;
/// Maximum length of a single request line, without the line terminator.
constexpr int kMaxLineBytes = 64 * 1024;
/// A client that does not read its events is disconnected when this many
/// bytes are pending in the socket's write buffer.
constexpr qint64 kMaxPendingWriteBytes = 16 * 1024 * 1024;
/// Time to wait for a graceful disconnect before aborting the socket.
constexpr int kCloseTimeoutMillis = 5000;

const QString kErrorBadJson = QStringLiteral("bad_json");
const QString kErrorLineTooLong = QStringLiteral("line_too_long");
const QString kErrorMissingField = QStringLiteral("missing_field");
const QString kErrorUnknownCommand = QStringLiteral("unknown_command");
const QString kErrorInvalidParam = QStringLiteral("invalid_param");
const QString kErrorUnknownControl = QStringLiteral("unknown_control");
const QString kErrorInvalidDeck = QStringLiteral("invalid_deck");
const QString kErrorFileNotFound = QStringLiteral("file_not_found");
const QString kErrorInternal = QStringLiteral("internal");

const QString kId = QStringLiteral("id");
const QString kCmd = QStringLiteral("cmd");
const QString kOk = QStringLiteral("ok");
const QString kResult = QStringLiteral("result");
const QString kError = QStringLiteral("error");
const QString kCode = QStringLiteral("code");
const QString kMessage = QStringLiteral("message");
const QString kEvent = QStringLiteral("event");
const QString kGroup = QStringLiteral("group");
const QString kKey = QStringLiteral("key");
const QString kValue = QStringLiteral("value");

struct ParamError {
    QString code;
    QString message;
};

bool jsonToInt(const QJsonValue& value, int* pResult) {
    if (!value.isDouble()) {
        return false;
    }
    const double number = value.toDouble();
    if (!std::isfinite(number) ||
            std::floor(number) != number ||
            number < static_cast<double>(std::numeric_limits<int>::min()) ||
            number > static_cast<double>(std::numeric_limits<int>::max())) {
        return false;
    }
    *pResult = static_cast<int>(number);
    return true;
}

bool readRequiredString(const QJsonObject& request,
        const QString& name,
        QString* pResult,
        ParamError* pError) {
    const QJsonValue value = request.value(name);
    if (value.isUndefined()) {
        *pError = ParamError{kErrorMissingField, name};
        return false;
    }
    if (!value.isString() || value.toString().isEmpty()) {
        *pError = ParamError{kErrorInvalidParam,
                QStringLiteral("%1 must be a non-empty string").arg(name)};
        return false;
    }
    *pResult = value.toString();
    return true;
}

bool readRequiredInt(const QJsonObject& request,
        const QString& name,
        int* pResult,
        ParamError* pError) {
    const QJsonValue value = request.value(name);
    if (value.isUndefined()) {
        *pError = ParamError{kErrorMissingField, name};
        return false;
    }
    if (!jsonToInt(value, pResult)) {
        *pError = ParamError{kErrorInvalidParam,
                QStringLiteral("%1 must be an integer").arg(name)};
        return false;
    }
    return true;
}

/// Reads the "group" and "key" parameters and checks that the control exists.
bool readExistingControl(const QJsonObject& request,
        ConfigKey* pKey,
        ParamError* pError) {
    QString group;
    QString item;
    if (!readRequiredString(request, kGroup, &group, pError) ||
            !readRequiredString(request, kKey, &item, pError)) {
        return false;
    }
    const ConfigKey key(group, item);
    // ControlObject::exists() neither warns nor asserts for missing controls.
    if (!ControlObject::exists(key)) {
        *pError = ParamError{kErrorUnknownControl,
                QStringLiteral("%1,%2 does not exist").arg(group, item)};
        return false;
    }
    *pKey = key;
    return true;
}

/// Reads an absolute path to an existing file.
bool readExistingFile(const QJsonObject& request,
        QString* pAbsoluteFilePath,
        ParamError* pError) {
    QString path;
    if (!readRequiredString(request, QStringLiteral("path"), &path, pError)) {
        return false;
    }
    const QFileInfo fileInfo(path);
    if (!fileInfo.isAbsolute()) {
        *pError = ParamError{kErrorInvalidParam,
                QStringLiteral("path must be absolute: %1").arg(path)};
        return false;
    }
    if (!fileInfo.exists() || !fileInfo.isFile()) {
        *pError = ParamError{kErrorFileNotFound, path};
        return false;
    }
    *pAbsoluteFilePath = fileInfo.absoluteFilePath();
    return true;
}

QJsonValue trackIdToJson(TrackId trackId) {
    if (!trackId.isValid()) {
        return QJsonValue(QJsonValue::Null);
    }
    return QJsonValue(trackId.toVariant().toInt());
}

/// Inserts the track fields of the track_loaded event (and of the deck_info
/// result) into pObject. All fields are null if there is no track.
void insertTrackFields(QJsonObject* pObject, const TrackPointer& pTrack) {
    if (!pTrack) {
        const QJsonValue nullValue(QJsonValue::Null);
        pObject->insert(QStringLiteral("path"), nullValue);
        pObject->insert(QStringLiteral("track_id"), nullValue);
        pObject->insert(QStringLiteral("artist"), nullValue);
        pObject->insert(QStringLiteral("title"), nullValue);
        pObject->insert(QStringLiteral("bpm"), nullValue);
        pObject->insert(kKey, nullValue);
        pObject->insert(QStringLiteral("duration"), nullValue);
        return;
    }
    pObject->insert(QStringLiteral("path"), pTrack->getLocation());
    pObject->insert(QStringLiteral("track_id"), trackIdToJson(pTrack->getId()));
    pObject->insert(QStringLiteral("artist"), pTrack->getArtist());
    pObject->insert(QStringLiteral("title"), pTrack->getTitle());
    pObject->insert(QStringLiteral("bpm"), pTrack->getBpm());
    pObject->insert(kKey, pTrack->getKeys().getGlobalKeyText());
    pObject->insert(QStringLiteral("duration"), pTrack->getDuration());
}

QString autoDJStateName(int state) {
    switch (static_cast<AutoDJProcessor::AutoDJState>(state)) {
    case AutoDJProcessor::ADJ_IDLE:
        return QStringLiteral("idle");
    case AutoDJProcessor::ADJ_LEFT_FADING:
        return QStringLiteral("left_fading");
    case AutoDJProcessor::ADJ_RIGHT_FADING:
        return QStringLiteral("right_fading");
    case AutoDJProcessor::ADJ_ENABLE_P1LOADED:
        return QStringLiteral("enable_p1_loaded");
    case AutoDJProcessor::ADJ_ENABLE_P1PLAYING:
        // Not part of PROTOCOL.md (which lists a non-existing
        // ADJ_READY_FADING). Currently never set by AutoDJProcessor.
        return QStringLiteral("enable_p1_playing");
    case AutoDJProcessor::ADJ_DISABLED:
        return QStringLiteral("disabled");
    }
    return QStringLiteral("unknown");
}

bool transitionModeFromName(const QString& name, AutoDJProcessor::TransitionMode* pMode) {
    if (name == QLatin1String("full_intro_outro")) {
        *pMode = AutoDJProcessor::TransitionMode::FullIntroOutro;
    } else if (name == QLatin1String("fade_at_outro_start")) {
        *pMode = AutoDJProcessor::TransitionMode::FadeAtOutroStart;
    } else if (name == QLatin1String("fixed_skip_silence")) {
        *pMode = AutoDJProcessor::TransitionMode::FixedSkipSilence;
    } else if (name == QLatin1String("fixed_full_track")) {
        *pMode = AutoDJProcessor::TransitionMode::FixedFullTrack;
    } else {
        return false;
    }
    return true;
}

QString transitionModeName(AutoDJProcessor::TransitionMode mode) {
    switch (mode) {
    case AutoDJProcessor::TransitionMode::FullIntroOutro:
        return QStringLiteral("full_intro_outro");
    case AutoDJProcessor::TransitionMode::FadeAtOutroStart:
        return QStringLiteral("fade_at_outro_start");
    case AutoDJProcessor::TransitionMode::FixedFullTrack:
        return QStringLiteral("fixed_full_track");
    case AutoDJProcessor::TransitionMode::FixedSkipSilence:
        return QStringLiteral("fixed_skip_silence");
    }
    return QStringLiteral("unknown");
}

} // anonymous namespace

struct RemoteControlServer::Reply {
    QJsonObject result;
    QString errorCode; // empty on success
    QString errorMessage;

    static Reply success(const QJsonObject& resultObject = QJsonObject()) {
        Reply reply;
        reply.result = resultObject;
        return reply;
    }

    static Reply failure(const QString& code, const QString& message) {
        Reply reply;
        reply.errorCode = code;
        reply.errorMessage = message;
        return reply;
    }

    static Reply failure(const ParamError& error) {
        return failure(error.code, error.message);
    }
};

/// A subscription of one connection to one control.
struct RemoteControlServer::Subscription {
    explicit Subscription(const ConfigKey& configKey)
            : key(configKey),
              proxy(configKey),
              minIntervalMillis(0),
              hasPendingValue(false),
              pendingValue(0.0) {
        timer.setSingleShot(true);
    }

    const ConfigKey key;
    ControlProxy proxy;
    QTimer timer;
    QElapsedTimer lastSent;
    int minIntervalMillis;
    bool hasPendingValue;
    double pendingValue;
};

/// State of one client connection. Owns the socket and the subscriptions.
/// Never deleted synchronously, only via deleteLater() when it is neither
/// busy processing requests nor connected anymore.
class RemoteControlServer::Connection : public QObject {
  public:
    Connection(QTcpSocket* pSocket, QObject* pParent)
            : QObject(pParent),
              m_pSocket(pSocket),
              busy(false),
              closing(false),
              disconnected(false) {
        m_pSocket->setParent(this);
    }

    QTcpSocket* socket() const {
        return m_pSocket;
    }

  private:
    QTcpSocket* const m_pSocket;

  public:
    QByteArray buffer;
    std::map<ConfigKey, std::unique_ptr<Subscription>> subscriptions;
    /// Requests are being processed. Prevents re-entrant processing if a
    /// request opens a nested event loop (e.g. a modal message box).
    bool busy;
    /// No more requests are processed and no more messages are sent.
    bool closing;
    bool disconnected;
};

RemoteControlServer::RemoteControlServer(
        UserSettingsPointer pConfig,
        PlayerManager* pPlayerManager,
        TrackCollectionManager* pTrackCollectionManager,
        Library* pLibrary,
        QObject* pParent)
        : QObject(pParent),
          m_pConfig(pConfig),
          m_pPlayerManager(pPlayerManager),
          m_pTrackCollectionManager(pTrackCollectionManager),
          m_pLibrary(pLibrary),
          m_pTcpServer(nullptr),
          m_pAutoDJStateTimer(nullptr),
          m_connectedDecks(0),
          m_autoDJPlaylistId(kInvalidPlaylistId),
          m_lastAutoDJState(-1),
          m_lastAutoDJQueueLength(-1) {
    const ConfigKey enabledKey(kConfigGroup, QStringLiteral("Enabled"));
    const ConfigKey portKey(kConfigGroup, QStringLiteral("Port"));
    // Make the options visible in mixxx.cfg
    if (!m_pConfig->exists(enabledKey)) {
        m_pConfig->setValue(enabledKey, false);
    }
    if (!m_pConfig->exists(portKey)) {
        m_pConfig->setValue(portKey, kDefaultPort);
    }
    if (!m_pConfig->getValue(enabledKey, false)) {
        kLogger.info() << "Disabled";
        return;
    }
    int port = m_pConfig->getValue(portKey, kDefaultPort);
    if (port < 1 || port > 65535) {
        kLogger.warning() << "Invalid port" << port << "- using" << kDefaultPort;
        port = kDefaultPort;
    }

    VERIFY_OR_DEBUG_ASSERT(m_pPlayerManager && m_pTrackCollectionManager && m_pLibrary) {
        return;
    }

    // The AutoDJProcessor is owned by the AutoDJFeature, which is a child
    // of the Library.
    m_pAutoDJProcessor = m_pLibrary->findChild<AutoDJProcessor*>();
    if (m_pAutoDJProcessor) {
        connect(m_pAutoDJProcessor.data(),
                &AutoDJProcessor::autoDJStateChanged,
                this,
                [this](AutoDJProcessor::AutoDJState state) {
                    onAutoDJStateChanged(static_cast<int>(state));
                });
    } else {
        kLogger.warning() << "AutoDJProcessor not found, Auto DJ commands will fail";
    }

    m_pAutoDJStateTimer = new QTimer(this);
    m_pAutoDJStateTimer->setSingleShot(true);
    m_pAutoDJStateTimer->setInterval(0);
    connect(m_pAutoDJStateTimer,
            &QTimer::timeout,
            this,
            &RemoteControlServer::slotSendAutoDJState);

    PlaylistDAO& dao = playlistDao();
    connect(&dao,
            &PlaylistDAO::tracksAdded,
            this,
            &RemoteControlServer::slotAutoDJQueueChanged);
    connect(&dao,
            &PlaylistDAO::tracksMoved,
            this,
            &RemoteControlServer::slotAutoDJQueueChanged);
    connect(&dao,
            &PlaylistDAO::tracksRemoved,
            this,
            &RemoteControlServer::slotAutoDJQueueChanged);

    connect(m_pPlayerManager,
            &PlayerManager::numberOfDecksChanged,
            this,
            &RemoteControlServer::slotNumberOfDecksChanged);
    slotNumberOfDecksChanged(m_pPlayerManager->numberOfDecks());

    m_pTcpServer = new QTcpServer(this);
    m_pTcpServer->setMaxPendingConnections(kMaxConnections);
    connect(m_pTcpServer,
            &QTcpServer::newConnection,
            this,
            &RemoteControlServer::slotNewConnection);
    if (m_pTcpServer->listen(QHostAddress::LocalHost, static_cast<quint16>(port))) {
        kLogger.info() << "Listening on 127.0.0.1 port" << port;
    } else {
        kLogger.warning() << "Failed to listen on 127.0.0.1 port" << port
                          << m_pTcpServer->errorString();
    }
}

RemoteControlServer::~RemoteControlServer() {
    if (m_pTcpServer) {
        m_pTcpServer->close();
    }
    // Delete all connections now, including those that are waiting for
    // deleteLater(). Their ControlProxy instances must not outlive the
    // controls of PlayerManager & co.
    const QList<QPointer<Connection>> connections = m_connections;
    m_connections.clear();
    for (const auto& pConnection : connections) {
        delete pConnection.data();
    }
}

bool RemoteControlServer::isListening() const {
    return m_pTcpServer && m_pTcpServer->isListening();
}

int RemoteControlServer::openConnectionCount() const {
    int count = 0;
    for (const auto& pConnection : std::as_const(m_connections)) {
        if (pConnection && !pConnection->closing) {
            ++count;
        }
    }
    return count;
}

void RemoteControlServer::slotNewConnection() {
    while (m_pTcpServer->hasPendingConnections()) {
        QTcpSocket* pSocket = m_pTcpServer->nextPendingConnection();
        if (!pSocket) {
            break;
        }
        if (openConnectionCount() >= kMaxConnections) {
            kLogger.warning() << "Too many connections, rejecting client";
            connect(pSocket,
                    &QAbstractSocket::disconnected,
                    pSocket,
                    &QObject::deleteLater);
            pSocket->disconnectFromHost();
            if (pSocket->state() == QAbstractSocket::UnconnectedState) {
                pSocket->deleteLater();
            }
            continue;
        }
        m_connections.removeAll(QPointer<Connection>());
        auto* pConnection = new Connection(pSocket, this);
        m_connections.append(QPointer<Connection>(pConnection));
        connect(pSocket,
                &QIODevice::readyRead,
                pConnection,
                [this, pConnection]() {
                    processIncomingData(pConnection);
                });
        connect(pSocket,
                &QAbstractSocket::disconnected,
                pConnection,
                [this, pConnection]() {
                    pConnection->disconnected = true;
                    closeConnection(pConnection);
                    maybeDeleteConnection(pConnection);
                });
        kLogger.info() << "Client connected," << openConnectionCount() << "open connection(s)";
        // Data might have arrived before the signals were connected
        processIncomingData(pConnection);
    }
}

void RemoteControlServer::closeConnection(Connection* pConnection) {
    if (pConnection->closing) {
        return;
    }
    pConnection->closing = true;
    // Subscriptions are deleted together with the connection. Until then
    // send() ignores all messages for this connection.
    QTcpSocket* pSocket = pConnection->socket();
    if (pSocket->state() != QAbstractSocket::UnconnectedState) {
        // Flushes pending data (e.g. a line_too_long error) before closing
        pSocket->disconnectFromHost();
    }
    if (pSocket->state() == QAbstractSocket::UnconnectedState) {
        pConnection->disconnected = true;
    } else {
        // Don't wait forever for a client that does not read
        QTimer::singleShot(kCloseTimeoutMillis, pConnection, [pSocket]() {
            pSocket->abort();
        });
    }
    maybeDeleteConnection(pConnection);
}

void RemoteControlServer::maybeDeleteConnection(Connection* pConnection) {
    if (pConnection->busy || !pConnection->disconnected) {
        return;
    }
    if (!pConnection->closing) {
        closeConnection(pConnection);
    }
    pConnection->deleteLater();
}

void RemoteControlServer::processIncomingData(Connection* pConnection) {
    if (pConnection->busy || pConnection->closing) {
        return;
    }
    pConnection->busy = true;
    QTcpSocket* pSocket = pConnection->socket();
    while (!pConnection->closing) {
        if (pSocket->bytesAvailable() > 0) {
            pConnection->buffer.append(pSocket->readAll());
        }
        const auto newlinePos = pConnection->buffer.indexOf('\n');
        if (newlinePos < 0) {
            if (pConnection->buffer.size() > kMaxLineBytes) {
                pConnection->buffer.clear();
                sendReply(pConnection,
                        QJsonValue(QJsonValue::Null),
                        Reply::failure(kErrorLineTooLong,
                                QStringLiteral("Line exceeds %1 bytes")
                                        .arg(kMaxLineBytes)));
                closeConnection(pConnection);
            }
            break;
        }
        QByteArray line = pConnection->buffer.left(newlinePos);
        pConnection->buffer.remove(0, newlinePos + 1);
        if (line.endsWith('\r')) {
            line.chop(1);
        }
        if (line.size() > kMaxLineBytes) {
            pConnection->buffer.clear();
            sendReply(pConnection,
                    QJsonValue(QJsonValue::Null),
                    Reply::failure(kErrorLineTooLong,
                            QStringLiteral("Line exceeds %1 bytes")
                                    .arg(kMaxLineBytes)));
            closeConnection(pConnection);
            break;
        }
        handleLine(pConnection, line);
    }
    pConnection->busy = false;
    maybeDeleteConnection(pConnection);
}

void RemoteControlServer::handleLine(Connection* pConnection, const QByteArray& line) {
    if (line.trimmed().isEmpty()) {
        return;
    }
    const QJsonValue nullId(QJsonValue::Null);
    QJsonParseError parseError;
    const QJsonDocument document = QJsonDocument::fromJson(line, &parseError);
    if (parseError.error != QJsonParseError::NoError) {
        sendReply(pConnection, nullId, Reply::failure(kErrorBadJson, parseError.errorString()));
        return;
    }
    if (!document.isObject()) {
        sendReply(pConnection,
                nullId,
                Reply::failure(kErrorBadJson, QStringLiteral("Not a JSON object")));
        return;
    }
    const QJsonObject request = document.object();
    const QJsonValue id = request.value(kId);
    if (id.isUndefined()) {
        sendReply(pConnection, nullId, Reply::failure(kErrorMissingField, kId));
        return;
    }
    int intId = 0;
    if (!id.isString() && !jsonToInt(id, &intId)) {
        sendReply(pConnection,
                nullId,
                Reply::failure(kErrorInvalidParam,
                        QStringLiteral("id must be an integer or a string")));
        return;
    }
    const QJsonValue cmd = request.value(kCmd);
    if (cmd.isUndefined()) {
        sendReply(pConnection, id, Reply::failure(kErrorMissingField, kCmd));
        return;
    }
    if (!cmd.isString()) {
        sendReply(pConnection,
                id,
                Reply::failure(kErrorInvalidParam, QStringLiteral("cmd must be a string")));
        return;
    }
    const Reply reply = dispatch(pConnection, cmd.toString(), request);
    sendReply(pConnection, id, reply);
}

RemoteControlServer::Reply RemoteControlServer::dispatch(
        Connection* pConnection,
        const QString& cmd,
        const QJsonObject& request) {
    if (cmd == QLatin1String("get")) {
        return handleGet(request);
    } else if (cmd == QLatin1String("set")) {
        return handleSet(request);
    } else if (cmd == QLatin1String("subscribe")) {
        return handleSubscribe(pConnection, request);
    } else if (cmd == QLatin1String("unsubscribe")) {
        return handleUnsubscribe(pConnection, request);
    } else if (cmd == QLatin1String("load")) {
        return handleLoad(request);
    } else if (cmd == QLatin1String("deck_info")) {
        return handleDeckInfo(request);
    } else if (cmd == QLatin1String("autodj_insert")) {
        return handleAutoDJInsert(request);
    } else if (cmd == QLatin1String("autodj_remove")) {
        return handleAutoDJRemove(request);
    } else if (cmd == QLatin1String("autodj_list")) {
        return handleAutoDJList();
    } else if (cmd == QLatin1String("autodj_clear")) {
        return handleAutoDJClear();
    } else if (cmd == QLatin1String("set_transition_mode")) {
        return handleSetTransitionMode(request);
    }
    return Reply::failure(kErrorUnknownCommand, cmd);
}

RemoteControlServer::Reply RemoteControlServer::handleGet(const QJsonObject& request) {
    ConfigKey key;
    ParamError error;
    if (!readExistingControl(request, &key, &error)) {
        return Reply::failure(error);
    }
    return Reply::success(QJsonObject{{kValue, ControlObject::get(key)}});
}

RemoteControlServer::Reply RemoteControlServer::handleSet(const QJsonObject& request) {
    ConfigKey key;
    ParamError error;
    if (!readExistingControl(request, &key, &error)) {
        return Reply::failure(error);
    }
    const QJsonValue jsonValue = request.value(kValue);
    double value;
    if (jsonValue.isUndefined()) {
        return Reply::failure(kErrorMissingField, kValue);
    } else if (jsonValue.isBool()) {
        value = jsonValue.toBool() ? 1.0 : 0.0;
    } else if (jsonValue.isDouble()) {
        value = jsonValue.toDouble();
    } else {
        return Reply::failure(kErrorInvalidParam,
                QStringLiteral("value must be a number or a boolean"));
    }

    // A separate proxy, so the change is reported to all subscriptions.
    ControlProxy proxy(key);
    if (key == ConfigKey(QStringLiteral("[AutoDJ]"), QStringLiteral("enabled")) &&
            value > 0.0 && !proxy.toBool() && numberOfPlayingDecks() >= 2) {
        // Auto DJ refuses to start while 2 or more decks are playing
        // (ADJ_BOTH_DECKS_PLAYING or ADJ_UNUSED_DECK_PLAYING). Don't even
        // try: that would pop up a modal message box in the GUI.
        return Reply::success(QJsonObject{{kValue, proxy.get()}});
    }
    proxy.set(value);
    return Reply::success(QJsonObject{{kValue, proxy.get()}});
}

RemoteControlServer::Reply RemoteControlServer::handleSubscribe(
        Connection* pConnection, const QJsonObject& request) {
    ConfigKey key;
    ParamError error;
    if (!readExistingControl(request, &key, &error)) {
        return Reply::failure(error);
    }
    int minIntervalMillis = 0;
    const QJsonValue intervalValue = request.value(QStringLiteral("min_interval_ms"));
    if (!intervalValue.isUndefined() && !intervalValue.isNull()) {
        if (!jsonToInt(intervalValue, &minIntervalMillis) || minIntervalMillis < 0) {
            return Reply::failure(kErrorInvalidParam,
                    QStringLiteral("min_interval_ms must be an integer >= 0"));
        }
    }

    auto it = pConnection->subscriptions.find(key);
    if (it != pConnection->subscriptions.end()) {
        it->second->minIntervalMillis = minIntervalMillis;
        return Reply::success(QJsonObject{{kValue, it->second->proxy.get()}});
    }

    auto pOwnedSubscription = std::make_unique<Subscription>(key);
    Subscription* pSubscription = pOwnedSubscription.get();
    pSubscription->minIntervalMillis = minIntervalMillis;
    pSubscription->proxy.connectValueChanged(pConnection,
            [this, pConnection, pSubscription](double value) {
                onSubscribedValueChanged(pConnection, pSubscription, value);
            });
    connect(&pSubscription->timer,
            &QTimer::timeout,
            pConnection,
            [this, pConnection, pSubscription]() {
                onSubscriptionTimeout(pConnection, pSubscription);
            });
    const double value = pSubscription->proxy.get();
    pConnection->subscriptions.emplace(key, std::move(pOwnedSubscription));
    return Reply::success(QJsonObject{{kValue, value}});
}

RemoteControlServer::Reply RemoteControlServer::handleUnsubscribe(
        Connection* pConnection, const QJsonObject& request) {
    QString group;
    QString item;
    ParamError error;
    if (!readRequiredString(request, kGroup, &group, &error) ||
            !readRequiredString(request, kKey, &item, &error)) {
        return Reply::failure(error);
    }
    // Unsubscribing something that is not subscribed is not an error
    pConnection->subscriptions.erase(ConfigKey(group, item));
    return Reply::success();
}

void RemoteControlServer::onSubscribedValueChanged(
        Connection* pConnection, Subscription* pSubscription, double value) {
    if (pSubscription->minIntervalMillis <= 0) {
        sendControlChanged(pConnection, pSubscription, value);
        return;
    }
    if (pSubscription->timer.isActive()) {
        // An event is already scheduled, it will carry the latest value.
        pSubscription->hasPendingValue = true;
        pSubscription->pendingValue = value;
        return;
    }
    const qint64 elapsedMillis = pSubscription->lastSent.isValid()
            ? pSubscription->lastSent.elapsed()
            : std::numeric_limits<qint64>::max();
    if (elapsedMillis >= pSubscription->minIntervalMillis) {
        sendControlChanged(pConnection, pSubscription, value);
        return;
    }
    pSubscription->hasPendingValue = true;
    pSubscription->pendingValue = value;
    pSubscription->timer.start(
            pSubscription->minIntervalMillis - static_cast<int>(elapsedMillis));
}

void RemoteControlServer::onSubscriptionTimeout(
        Connection* pConnection, Subscription* pSubscription) {
    if (!pSubscription->hasPendingValue) {
        return;
    }
    sendControlChanged(pConnection, pSubscription, pSubscription->pendingValue);
}

void RemoteControlServer::sendControlChanged(
        Connection* pConnection, Subscription* pSubscription, double value) {
    pSubscription->hasPendingValue = false;
    pSubscription->lastSent.start();
    send(pConnection,
            QJsonObject{
                    {kEvent, QStringLiteral("control_changed")},
                    {kGroup, pSubscription->key.group},
                    {kKey, pSubscription->key.item},
                    {kValue, value},
            });
}

RemoteControlServer::Reply RemoteControlServer::handleLoad(const QJsonObject& request) {
    ParamError error;
    int deck = 0;
    if (!readRequiredInt(request, QStringLiteral("deck"), &deck, &error)) {
        return Reply::failure(error);
    }
    if (deck < 1 || deck > m_pPlayerManager->numberOfDecks()) {
        return Reply::failure(kErrorInvalidDeck,
                QStringLiteral("deck must be in 1..%1")
                        .arg(m_pPlayerManager->numberOfDecks()));
    }
    QString filePath;
    if (!readExistingFile(request, &filePath, &error)) {
        return Reply::failure(error);
    }
    bool play = false;
    const QJsonValue playValue = request.value(QStringLiteral("play"));
    if (!playValue.isUndefined() && !playValue.isNull()) {
        if (!playValue.isBool()) {
            return Reply::failure(kErrorInvalidParam, QStringLiteral("play must be a boolean"));
        }
        play = playValue.toBool();
    }
    BaseTrackPlayer* pPlayer = m_pPlayerManager->getDeckBase(deck - 1);
    if (!pPlayer) {
        return Reply::failure(kErrorInvalidDeck, QString::number(deck));
    }
    // Same as Library::slotLoadLocationToPlayer(), but without the
    // "clone deck on double load" logic of PlayerManager.
    const TrackPointer pTrack = m_pTrackCollectionManager->getOrAddTrack(
            TrackRef::fromFilePath(filePath));
    if (!pTrack) {
        return Reply::failure(kErrorInternal,
                QStringLiteral("Failed to add track to the library: %1").arg(filePath));
    }
    // Asynchronous: confirmed by the track_loaded event
    pPlayer->slotLoadTrack(pTrack, play);
    return Reply::success();
}

void RemoteControlServer::slotNumberOfDecksChanged(int decks) {
    for (int i = m_connectedDecks; i < decks; ++i) {
        BaseTrackPlayer* pPlayer = m_pPlayerManager->getDeckBase(i);
        VERIFY_OR_DEBUG_ASSERT(pPlayer) {
            return;
        }
        const int deckNumber = i + 1;
        const QString group = PlayerManager::groupForDeck(i);
        connect(pPlayer,
                &BaseTrackPlayer::newTrackLoaded,
                this,
                [this, deckNumber, group](TrackPointer pTrack) {
                    onTrackLoaded(deckNumber, group, pTrack);
                });
        m_connectedDecks = i + 1;
    }
}

void RemoteControlServer::onTrackLoaded(
        int deckNumber, const QString& group, const TrackPointer& pTrack) {
    if (!pTrack || openConnectionCount() == 0) {
        return;
    }
    QJsonObject message{
            {kEvent, QStringLiteral("track_loaded")},
            {QStringLiteral("deck"), deckNumber},
            {kGroup, group},
    };
    insertTrackFields(&message, pTrack);
    broadcast(message);
}

RemoteControlServer::Reply RemoteControlServer::handleDeckInfo(const QJsonObject& request) {
    ParamError error;
    int deck = 0;
    if (!readRequiredInt(request, QStringLiteral("deck"), &deck, &error)) {
        return Reply::failure(error);
    }
    if (deck < 1 || deck > m_pPlayerManager->numberOfDecks()) {
        return Reply::failure(kErrorInvalidDeck,
                QStringLiteral("deck must be in 1..%1")
                        .arg(m_pPlayerManager->numberOfDecks()));
    }
    BaseTrackPlayer* pPlayer = m_pPlayerManager->getDeckBase(deck - 1);
    if (!pPlayer) {
        return Reply::failure(kErrorInvalidDeck, QString::number(deck));
    }
    const QString group = PlayerManager::groupForDeck(deck - 1);
    // Set as soon as a load is requested, i.e. possibly before the
    // track_loaded event of that load.
    const TrackPointer pTrack = pPlayer->getLoadedTrack();
    QJsonObject result{
            {QStringLiteral("deck"), deck},
            {kGroup, group},
            {QStringLiteral("loaded"), static_cast<bool>(pTrack)},
            {QStringLiteral("playing"),
                    ControlObject::get(ConfigKey(group, QStringLiteral("play"))) > 0.0},
    };
    insertTrackFields(&result, pTrack);
    return Reply::success(result);
}

PlaylistDAO& RemoteControlServer::playlistDao() const {
    return m_pTrackCollectionManager->internalCollection()->getPlaylistDAO();
}

int RemoteControlServer::autoDJPlaylistId() {
    if (m_autoDJPlaylistId == kInvalidPlaylistId) {
        m_autoDJPlaylistId = playlistDao().getPlaylistIdFromName(AUTODJ_TABLE);
    }
    return m_autoDJPlaylistId;
}

QList<int> RemoteControlServer::autoDJQueuePositions() {
    QList<int> positions;
    QSqlQuery query(m_pTrackCollectionManager->internalCollection()->database());
    query.prepare(QStringLiteral(
            "SELECT position FROM PlaylistTracks "
            "WHERE playlist_id = :playlist_id ORDER BY position ASC"));
    query.bindValue(QStringLiteral(":playlist_id"), autoDJPlaylistId());
    if (!query.exec()) {
        kLogger.warning() << "Failed to query the Auto DJ queue" << query.lastError();
        return positions;
    }
    while (query.next()) {
        positions.append(query.value(0).toInt());
    }
    return positions;
}

int RemoteControlServer::autoDJQueueLength() {
    const int playlistId = autoDJPlaylistId();
    if (playlistId == kInvalidPlaylistId) {
        return 0;
    }
    return std::max(playlistDao().tracksInPlaylist(playlistId), 0);
}

RemoteControlServer::Reply RemoteControlServer::handleAutoDJInsert(const QJsonObject& request) {
    ParamError error;
    QString filePath;
    if (!readExistingFile(request, &filePath, &error)) {
        return Reply::failure(error);
    }
    int position = -1;
    const QJsonValue positionValue = request.value(QStringLiteral("position"));
    if (!positionValue.isUndefined() && !positionValue.isNull()) {
        if (!jsonToInt(positionValue, &position) || position < -1) {
            return Reply::failure(kErrorInvalidParam,
                    QStringLiteral("position must be an integer >= -1"));
        }
    }
    const int playlistId = autoDJPlaylistId();
    if (playlistId == kInvalidPlaylistId) {
        return Reply::failure(kErrorInternal, QStringLiteral("Auto DJ playlist not found"));
    }
    // Adds the track to the library if needed
    const TrackPointer pTrack = m_pTrackCollectionManager->getOrAddTrack(
            TrackRef::fromFilePath(filePath));
    if (!pTrack || !pTrack->getId().isValid()) {
        return Reply::failure(kErrorInternal,
                QStringLiteral("Failed to add track to the library: %1").arg(filePath));
    }
    const TrackId trackId = pTrack->getId();

    // Map the 0-based queue index to the (1-based) PlaylistDAO position
    const QList<int> positions = autoDJQueuePositions();
    int finalIndex;
    int daoPosition;
    if (position < 0 || position >= positions.size()) {
        finalIndex = static_cast<int>(positions.size());
        daoPosition = positions.isEmpty() ? 1 : positions.last() + 1;
    } else {
        finalIndex = position;
        daoPosition = positions.at(position);
    }
    if (!playlistDao().insertTrackIntoPlaylist(trackId, playlistId, daoPosition)) {
        return Reply::failure(kErrorInternal,
                QStringLiteral("Failed to insert track into the Auto DJ queue"));
    }
    return Reply::success(QJsonObject{
            {QStringLiteral("track_id"), trackIdToJson(trackId)},
            {QStringLiteral("position"), finalIndex},
    });
}

RemoteControlServer::Reply RemoteControlServer::handleAutoDJRemove(const QJsonObject& request) {
    ParamError error;
    int position = 0;
    if (!readRequiredInt(request, QStringLiteral("position"), &position, &error)) {
        return Reply::failure(error);
    }
    if (position < 0) {
        return Reply::failure(kErrorInvalidParam,
                QStringLiteral("position must be an integer >= 0"));
    }
    const int playlistId = autoDJPlaylistId();
    if (playlistId == kInvalidPlaylistId) {
        return Reply::failure(kErrorInternal, QStringLiteral("Auto DJ playlist not found"));
    }
    // Same ordering as autodj_list, so the 0-based index matches it
    QSqlQuery query(m_pTrackCollectionManager->internalCollection()->database());
    query.prepare(QStringLiteral(
            "SELECT position, track_id FROM PlaylistTracks "
            "WHERE playlist_id = :playlist_id ORDER BY position ASC"));
    query.bindValue(QStringLiteral(":playlist_id"), playlistId);
    if (!query.exec()) {
        kLogger.warning() << "Failed to query the Auto DJ queue" << query.lastError();
        return Reply::failure(kErrorInternal, QStringLiteral("Database query failed"));
    }
    QList<int> daoPositions;
    QList<TrackId> trackIds;
    while (query.next()) {
        daoPositions.append(query.value(0).toInt());
        trackIds.append(TrackId(query.value(1)));
    }
    if (position >= daoPositions.size()) {
        return Reply::failure(kErrorInvalidParam,
                QStringLiteral("position %1 is out of range (queue length %2)")
                        .arg(QString::number(position),
                                QString::number(daoPositions.size())));
    }
    const TrackId trackId = trackIds.at(position);
    if (position == 0 && m_pAutoDJProcessor &&
            m_pAutoDJProcessor->getState() != AutoDJProcessor::ADJ_DISABLED) {
        // While Auto DJ is enabled the first queue entry is the track it
        // has already loaded into the idle deck: it stays on top of the
        // queue until it starts playing. Removing it would desync Auto DJ.
        bool loaded = m_pAutoDJProcessor->nextTrackLoaded();
        const int decks = m_pPlayerManager->numberOfDecks();
        for (int i = 0; !loaded && i < decks; ++i) {
            BaseTrackPlayer* pPlayer = m_pPlayerManager->getDeckBase(i);
            if (!pPlayer) {
                continue;
            }
            const TrackPointer pLoaded = pPlayer->getLoadedTrack();
            loaded = pLoaded && pLoaded->getId() == trackId;
        }
        if (loaded) {
            return Reply::failure(kErrorInvalidParam,
                    QStringLiteral(
                            "position 0 is the next track, already loaded into "
                            "a deck by Auto DJ; it cannot be removed while Auto "
                            "DJ is enabled"));
        }
    }
    const int before = static_cast<int>(daoPositions.size());
    // Emits tracksRemoved, which triggers the autodj_state event
    playlistDao().removeTrackFromPlaylist(playlistId, daoPositions.at(position));
    const int after = autoDJQueueLength();
    if (after != before - 1) {
        return Reply::failure(kErrorInternal,
                QStringLiteral("Failed to remove track from the Auto DJ queue"));
    }
    return Reply::success(QJsonObject{
            {QStringLiteral("removed_track_id"), trackIdToJson(trackId)},
            {QStringLiteral("queue_length"), after},
    });
}

RemoteControlServer::Reply RemoteControlServer::handleAutoDJList() {
    const int playlistId = autoDJPlaylistId();
    if (playlistId == kInvalidPlaylistId) {
        return Reply::failure(kErrorInternal, QStringLiteral("Auto DJ playlist not found"));
    }
    // LEFT JOIN: every queue entry is listed, so the indices match the
    // positions used by autodj_insert.
    QSqlQuery query(m_pTrackCollectionManager->internalCollection()->database());
    query.prepare(QStringLiteral(
            "SELECT PlaylistTracks.track_id, track_locations.location, "
            "library.artist, library.title, library.bpm, library.key, "
            "library.duration "
            "FROM PlaylistTracks "
            "LEFT JOIN library ON library.id = PlaylistTracks.track_id "
            "LEFT JOIN track_locations ON track_locations.id = library.location "
            "WHERE PlaylistTracks.playlist_id = :playlist_id "
            "ORDER BY PlaylistTracks.position ASC"));
    query.bindValue(QStringLiteral(":playlist_id"), playlistId);
    if (!query.exec()) {
        kLogger.warning() << "Failed to query the Auto DJ queue" << query.lastError();
        return Reply::failure(kErrorInternal, QStringLiteral("Database query failed"));
    }
    QJsonArray tracks;
    int index = 0;
    while (query.next()) {
        tracks.append(QJsonObject{
                {QStringLiteral("position"), index},
                {QStringLiteral("track_id"), trackIdToJson(TrackId(query.value(0)))},
                {QStringLiteral("path"), query.value(1).toString()},
                {QStringLiteral("artist"), query.value(2).toString()},
                {QStringLiteral("title"), query.value(3).toString()},
                {QStringLiteral("bpm"), query.value(4).toDouble()},
                {kKey, query.value(5).toString()},
                {QStringLiteral("duration"), query.value(6).toDouble()},
        });
        ++index;
    }
    return Reply::success(QJsonObject{{QStringLiteral("tracks"), tracks}});
}

RemoteControlServer::Reply RemoteControlServer::handleAutoDJClear() {
    const int playlistId = autoDJPlaylistId();
    if (playlistId == kInvalidPlaylistId) {
        return Reply::failure(kErrorInternal, QStringLiteral("Auto DJ playlist not found"));
    }
    const int before = autoDJQueueLength();
    // Keeps the first track if it is already loaded into a deck by Auto DJ
    playlistDao().clearAutoDJQueue();
    const int after = autoDJQueueLength();
    return Reply::success(QJsonObject{{QStringLiteral("removed"), std::max(before - after, 0)}});
}

RemoteControlServer::Reply RemoteControlServer::handleSetTransitionMode(
        const QJsonObject& request) {
    ParamError error;
    QString modeName;
    if (!readRequiredString(request, QStringLiteral("mode"), &modeName, &error)) {
        return Reply::failure(error);
    }
    AutoDJProcessor::TransitionMode mode;
    if (!transitionModeFromName(modeName, &mode)) {
        return Reply::failure(kErrorInvalidParam,
                QStringLiteral("Unknown transition mode: %1").arg(modeName));
    }
    bool hasSeconds = false;
    double seconds = 0.0;
    const QJsonValue secondsValue = request.value(QStringLiteral("seconds"));
    if (!secondsValue.isUndefined() && !secondsValue.isNull()) {
        if (!secondsValue.isDouble() || !std::isfinite(secondsValue.toDouble()) ||
                secondsValue.toDouble() < 0.0 ||
                secondsValue.toDouble() > static_cast<double>(
                                                  std::numeric_limits<int>::max())) {
            return Reply::failure(kErrorInvalidParam,
                    QStringLiteral("seconds must be a number >= 0"));
        }
        hasSeconds = true;
        seconds = secondsValue.toDouble();
    }
    if (!m_pAutoDJProcessor) {
        return Reply::failure(kErrorInternal, QStringLiteral("Auto DJ is not available"));
    }
    if (hasSeconds) {
        // AutoDJProcessor only supports whole seconds
        const int wholeSeconds = static_cast<int>(std::lround(seconds));
        m_pAutoDJProcessor->setTransitionTime(wholeSeconds);
        // Update the spin box of the Auto DJ view (if any). The processor
        // itself never emits this signal.
        emit m_pAutoDJProcessor->transitionTimeChanged(wholeSeconds);
    }
    m_pAutoDJProcessor->setTransitionMode(mode);
    return Reply::success(QJsonObject{
            {QStringLiteral("mode"), transitionModeName(m_pAutoDJProcessor->getTransitionMode())},
            {QStringLiteral("seconds"), m_pAutoDJProcessor->getTransitionTime()},
    });
}

QJsonObject RemoteControlServer::autoDJStateMessage() {
    const int state = m_pAutoDJProcessor
            ? static_cast<int>(m_pAutoDJProcessor->getState())
            : static_cast<int>(AutoDJProcessor::ADJ_DISABLED);
    const int queueLength = autoDJQueueLength();
    m_lastAutoDJState = state;
    m_lastAutoDJQueueLength = queueLength;
    return QJsonObject{
            {kEvent, QStringLiteral("autodj_state")},
            {QStringLiteral("state"), autoDJStateName(state)},
            {QStringLiteral("queue_length"), queueLength},
    };
}

void RemoteControlServer::onAutoDJStateChanged(int state) {
    if (openConnectionCount() == 0) {
        return;
    }
    // AutoDJProcessor also emits the unchanged state when it refuses to
    // start. Only report real changes.
    if (state == m_lastAutoDJState && autoDJQueueLength() == m_lastAutoDJQueueLength) {
        return;
    }
    broadcast(autoDJStateMessage());
}

void RemoteControlServer::slotAutoDJQueueChanged(const QSet<int>& playlistIds) {
    if (!playlistIds.contains(autoDJPlaylistId())) {
        return;
    }
    // Coalesce bursts of changes (e.g. clearing or shuffling the queue)
    m_pAutoDJStateTimer->start();
}

void RemoteControlServer::slotSendAutoDJState() {
    if (openConnectionCount() == 0) {
        return;
    }
    broadcast(autoDJStateMessage());
}

int RemoteControlServer::numberOfPlayingDecks() const {
    int playing = 0;
    const int decks = m_pPlayerManager->numberOfDecks();
    for (int i = 0; i < decks; ++i) {
        if (ControlObject::get(ConfigKey(PlayerManager::groupForDeck(i),
                    QStringLiteral("play"))) > 0.0) {
            ++playing;
        }
    }
    return playing;
}

void RemoteControlServer::send(Connection* pConnection, const QJsonObject& message) {
    if (pConnection->closing) {
        return;
    }
    QTcpSocket* pSocket = pConnection->socket();
    if (pSocket->bytesToWrite() > kMaxPendingWriteBytes) {
        kLogger.warning() << "Client does not read its messages, disconnecting";
        closeConnection(pConnection);
        return;
    }
    QByteArray data = QJsonDocument(message).toJson(QJsonDocument::Compact);
    data.append('\n');
    pSocket->write(data);
}

void RemoteControlServer::sendReply(
        Connection* pConnection, const QJsonValue& id, const Reply& reply) {
    QJsonObject message{{kId, id}};
    if (reply.errorCode.isEmpty()) {
        message.insert(kOk, true);
        message.insert(kResult, reply.result);
    } else {
        message.insert(kOk, false);
        message.insert(kError,
                QJsonObject{
                        {kCode, reply.errorCode},
                        {kMessage, reply.errorMessage},
                });
    }
    send(pConnection, message);
}

void RemoteControlServer::broadcast(const QJsonObject& message) {
    // Copy: send() might close connections
    const QList<QPointer<Connection>> connections = m_connections;
    for (const auto& pConnection : connections) {
        if (pConnection && !pConnection->closing) {
            send(pConnection.data(), message);
        }
    }
}
