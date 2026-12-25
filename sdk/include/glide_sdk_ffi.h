#ifndef GLIDE_SDK_FFI_H
#define GLIDE_SDK_FFI_H

#include <stdint.h>

#if defined(_WIN32)
  #if defined(GLIDE_SDK_BUILDING)
    #define GLIDE_API __declspec(dllexport)
  #else
    #define GLIDE_API __declspec(dllimport)
  #endif
#else
  #define GLIDE_API __attribute__((visibility("default")))
#endif

#ifdef __cplusplus
extern "C" {
#endif

typedef struct GlideClientHandle GlideClientHandle;

typedef enum GlideStatus {
    GLIDE_OK = 0,
    GLIDE_INVALID_ARGUMENT = 1,
    GLIDE_TIMEOUT = 2,
    GLIDE_AUTHENTICATION_FAILED = 3,
    GLIDE_CONNECTION_ERROR = 4,
    GLIDE_PROTOCOL_ERROR = 5,
    GLIDE_SERVER_ERROR = 6,
    GLIDE_INTERNAL_ERROR = 7,
    GLIDE_STORAGE_ERROR = 8
} GlideStatus;

/* Thread-local error text. Do not free or retain past the next call on this thread. */
GLIDE_API const char *glide_last_error(void);

/* Blocking calls: invoke from a worker thread, not a UI thread. */

/*
 * Connects without local storage. The application acknowledges received
 * messages itself through glide_client_acknowledge.
 */
GLIDE_API int32_t glide_client_connect(
    const char *server_url,
    const char *credential,
    GlideClientHandle **out_client
);

/*
 * Connects with a JSON configuration object:
 *   server_url, credential        required
 *   store_path                    SQLite database file for local storage
 *   auto_acknowledge              default 1
 *   max_send_attempts             default 3, direct messages only
 *   connect_timeout_ms            default 10000
 *   request_timeout_ms            default 10000
 * Unknown fields are rejected. With a store, received direct messages are
 * acknowledged after they are stored, and stored messages can be read with
 * glide_client_messages and glide_client_conversations.
 */
GLIDE_API int32_t glide_client_connect_with_config(
    const char *config_json,
    GlideClientHandle **out_client
);

/*
 * client_message_id may be NULL to generate a random ID. Persist the supplied ID
 * before sending if the application needs resend/recovery semantics.
 * On success, out_ack_json contains the server ACK and must be freed.
 */
GLIDE_API int32_t glide_client_send_chat(
    GlideClientHandle *client,
    const char *to,
    const char *ticket,
    const char *client_message_id,
    int32_t message_type,
    const char *content,
    char **out_ack_json
);

GLIDE_API int32_t glide_client_send_group(
    GlideClientHandle *client,
    const char *channel_id,
    const char *ticket,
    const char *client_message_id,
    int32_t message_type,
    const char *content,
    char **out_ack_json
);

/* Confirms receipt of a chat message. Not needed with auto_acknowledge. */
/* chat_json is the data object from a "chat" event. */
GLIDE_API int32_t glide_client_acknowledge(
    GlideClientHandle *client,
    const char *chat_json
);

/* timeout_ms == 0 polls without waiting. Timeout returns GLIDE_TIMEOUT and NULL. */
GLIDE_API int32_t glide_client_next_event(
    GlideClientHandle *client,
    uint64_t timeout_ms,
    char **out_event_json
);

/*
 * Requires a client opened with store_path.
 * Returns up to limit stored messages of one direct conversation, oldest
 * first, as a JSON array. before_id == 0 starts at the newest message.
 * Each message has: id, client_message_id, direction ("incoming" or
 * "outgoing"), conversation_id, from, to, mid, seq, message_type, content,
 * send_at and state ("queued", "sending", "sent", "delivered", "failed" or
 * "received"). "delivered" is not a read receipt.
 */
GLIDE_API int32_t glide_client_messages(
    GlideClientHandle *client,
    const char *conversation_id,
    int64_t before_id,
    uint32_t limit,
    char **out_messages_json
);

/* Requires a client opened with store_path. Returns [{conversation_id, last_message}], newest first. */
GLIDE_API int32_t glide_client_conversations(
    GlideClientHandle *client,
    char **out_conversations_json
);

GLIDE_API void glide_client_disconnect(GlideClientHandle *client);
GLIDE_API void glide_client_destroy(GlideClientHandle *client);
GLIDE_API void glide_string_free(char *value);

#ifdef __cplusplus
}
#endif

#endif
