#pragma once

#include <QByteArray>
#include <QJsonObject>
#include <QJsonValue>
#include <QList>
#include <QObject>
#include <QPointer>
#include <QSet>
#include <QString>

#include "preferences/usersettings.h"
#include "track/track_decl.h"

class AutoDJProcessor;
class Library;
class PlayerManager;
class PlaylistDAO;
class QTcpServer;
class QTimer;
class TrackCollectionManager;

/// Local remote control server (JSON lines over TCP).
///
/// Lets an external process on the same machine read/write controls,
/// subscribe to control changes, load tracks into decks and manage the
/// Auto DJ queue. The protocol is documented in PROTOCOL.md of the DJ-IA
/// project.
///
/// The server only listens on the loopback interface (127.0.0.1) and is
/// disabled by default. It is configured in mixxx.cfg:
///
///   [RemoteControl]
///   Enabled 0|1
///   Port 7766
///
/// Everything runs in the main (GUI) thread. The instance must be destroyed
/// before PlayerManager, Library and TrackCollectionManager.
class RemoteControlServer : public QObject {
    Q_OBJECT
  public:
    RemoteControlServer(
            UserSettingsPointer pConfig,
            PlayerManager* pPlayerManager,
            TrackCollectionManager* pTrackCollectionManager,
            Library* pLibrary,
            QObject* pParent = nullptr);
    ~RemoteControlServer() override;

    bool isListening() const;

  private slots:
    void slotNewConnection();
    void slotNumberOfDecksChanged(int decks);
    void slotAutoDJQueueChanged(const QSet<int>& playlistIds);
    void slotSendAutoDJState();

  private:
    class Connection;
    struct Subscription;
    struct Reply;

    void processIncomingData(Connection* pConnection);
    void handleLine(Connection* pConnection, const QByteArray& line);
    Reply dispatch(Connection* pConnection,
            const QString& cmd,
            const QJsonObject& request);

    Reply handleGet(const QJsonObject& request);
    Reply handleSet(const QJsonObject& request);
    Reply handleSubscribe(Connection* pConnection, const QJsonObject& request);
    Reply handleUnsubscribe(Connection* pConnection, const QJsonObject& request);
    Reply handleLoad(const QJsonObject& request);
    Reply handleDeckInfo(const QJsonObject& request);
    Reply handleAutoDJInsert(const QJsonObject& request);
    Reply handleAutoDJRemove(const QJsonObject& request);
    Reply handleAutoDJList();
    Reply handleAutoDJClear();
    Reply handleSetTransitionMode(const QJsonObject& request);

    void onSubscribedValueChanged(Connection* pConnection,
            Subscription* pSubscription,
            double value);
    void onSubscriptionTimeout(Connection* pConnection, Subscription* pSubscription);
    void sendControlChanged(Connection* pConnection, Subscription* pSubscription, double value);

    void onTrackLoaded(int deckNumber, const QString& group, const TrackPointer& pTrack);
    void onAutoDJStateChanged(int state);

    void send(Connection* pConnection, const QJsonObject& message);
    void sendReply(Connection* pConnection, const QJsonValue& id, const Reply& reply);
    void broadcast(const QJsonObject& message);
    void closeConnection(Connection* pConnection);
    void maybeDeleteConnection(Connection* pConnection);
    int openConnectionCount() const;

    PlaylistDAO& playlistDao() const;
    int autoDJPlaylistId();
    /// Positions (PlaylistDAO, 1-based, ascending) of the Auto DJ queue.
    QList<int> autoDJQueuePositions();
    int autoDJQueueLength();
    QJsonObject autoDJStateMessage();
    int numberOfPlayingDecks() const;

    const UserSettingsPointer m_pConfig;
    PlayerManager* const m_pPlayerManager;
    TrackCollectionManager* const m_pTrackCollectionManager;
    Library* const m_pLibrary;
    QPointer<AutoDJProcessor> m_pAutoDJProcessor;

    QTcpServer* m_pTcpServer;
    QTimer* m_pAutoDJStateTimer;
    /// All connections that have not been deleted yet, including those
    /// that are closing. Entries become null after deletion.
    QList<QPointer<Connection>> m_connections;
    int m_connectedDecks;
    int m_autoDJPlaylistId;
    int m_lastAutoDJState;
    int m_lastAutoDJQueueLength;
};
