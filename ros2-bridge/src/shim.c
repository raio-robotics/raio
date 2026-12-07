// ROS 2 subscriptions that take serialized messages, and publishers that publish them, for any
// installed message type.
//
// The type support is loaded by name at runtime from lib<package>__rosidl_typesupport_c.so, so
// no message type needs code generated for it. Rust calls these functions through raio-ros2.
//
// Messages are taken into a ring of buffers that rmw keeps and reuses. A taken buffer is loaned
// to the caller until it releases it, from any thread; while every buffer is on loan, messages
// are taken into a scratch buffer that the next take overwrites.
//
// Every subscription in a process shares one ROS context and node, created by the first open
// and destroyed by the last close.
//
// A subscription either waits for messages itself (`raio_ros_take` with a timeout) or lets the
// middleware call back when one arrives (`raio_ros_on_message`), so that no thread of ours waits.

#include <dlfcn.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <rcl/error_handling.h>
#include <rcl/rcl.h>
#include <rcl/wait.h>
#include <rmw/serialized_message.h>
#include <rosidl_runtime_c/message_type_support_struct.h>

#define RAIO_ROS_SLOTS 8

// The process's ROS context and node, and how many subscriptions use them.
static struct {
  pthread_mutex_t lock;
  int users;
  rcl_context_t context;
  rcl_node_t node;
} shared = {.lock = PTHREAD_MUTEX_INITIALIZER};

typedef struct raio_ros_subscription {
  rcl_subscription_t subscription;
  rcl_guard_condition_t interrupt;  // Ends a waiting take early, for `raio_ros_interrupt`.
  rcl_wait_set_t wait_set;
  // RAIO_ROS_SLOTS loanable buffers, then the scratch buffer.
  rcl_serialized_message_t buffers[RAIO_ROS_SLOTS + 1];
  atomic_int loaned[RAIO_ROS_SLOTS];
  int next;     // The buffer to try first at the next take.
  int buffers_ready;  // How many buffers `raio_ros_open` initialized.
  int stage;  // How far `raio_ros_open` got, so that `raio_ros_close` undoes only that.
              // 1: joined the node, 2: subscribed, 3: can be interrupted, 4: has a wait set.
} raio_ros_subscription;

static void set_error(char *error, size_t size, const char *what) {
  snprintf(error, size, "%s: %s", what, rcl_get_error_string().str);
  rcl_reset_error();
}

// "sensor_msgs/msg/Image" -> the C type support of sensor_msgs/msg/Image.
static const rosidl_message_type_support_t *load_type_support(
    const char *type, char *error, size_t size) {
  char package[256], name[256];
  if (sscanf(type, "%255[^/]/msg/%255s", package, name) != 2) {
    snprintf(error, size, "%s is not a message type such as sensor_msgs/msg/Image", type);
    return NULL;
  }
  char library[600], symbol[700];
  snprintf(library, sizeof library, "lib%s__rosidl_typesupport_c.so", package);
  snprintf(symbol, sizeof symbol,
           "rosidl_typesupport_c__get_message_type_support_handle__%s__msg__%s", package, name);
  // The library stays loaded for the life of the process, as its type support must.
  void *handle = dlopen(library, RTLD_NOW | RTLD_GLOBAL);
  if (handle == NULL) {
    snprintf(error, size, "cannot load %s: %s", library, dlerror());
    return NULL;
  }
  typedef const rosidl_message_type_support_t *(*getter)(void);
  getter get = (getter)dlsym(handle, symbol);
  if (get == NULL) {
    snprintf(error, size, "%s has no message type %s", library, type);
    return NULL;
  }
  return get();
}

// Cleanup cannot do anything about a failure, so its results are discarded on purpose.
static void ignore(int result) { (void)result; }

// Use the process's ROS node, creating it (named `node_name`) if no subscription has.
// Return 0, or -1 and describe the problem in `error`.
static int join_node(const char *node_name, char *error, size_t size) {
  pthread_mutex_lock(&shared.lock);
  int result = 0;
  if (shared.users == 0) {
    rcl_init_options_t init_options = rcl_get_zero_initialized_init_options();
    rcl_node_options_t node_options = rcl_node_get_default_options();
    shared.context = rcl_get_zero_initialized_context();
    shared.node = rcl_get_zero_initialized_node();
    if (rcl_init_options_init(&init_options, rcutils_get_default_allocator()) != RCL_RET_OK) {
      set_error(error, size, "cannot initialize ROS options");
      result = -1;
    } else {
      rcl_ret_t ret = rcl_init(0, NULL, &init_options, &shared.context);
      ignore(rcl_init_options_fini(&init_options));
      if (ret != RCL_RET_OK) {
        set_error(error, size, "cannot initialize ROS");
        result = -1;
      } else if (rcl_node_init(&shared.node, node_name, "", &shared.context, &node_options) !=
                 RCL_RET_OK) {
        set_error(error, size, "cannot create the ROS node");
        ignore(rcl_shutdown(&shared.context));
        ignore(rcl_context_fini(&shared.context));
        result = -1;
      }
    }
  }
  if (result == 0) shared.users++;
  pthread_mutex_unlock(&shared.lock);
  return result;
}

// Stop using the process's ROS node; the last subscription to leave destroys it.
static void leave_node(void) {
  pthread_mutex_lock(&shared.lock);
  if (--shared.users == 0) {
    ignore(rcl_node_fini(&shared.node));
    ignore(rcl_shutdown(&shared.context));
    ignore(rcl_context_fini(&shared.context));
  }
  pthread_mutex_unlock(&shared.lock);
}

void raio_ros_close(raio_ros_subscription *s) {
  if (s == NULL) return;
  for (int i = 0; i < s->buffers_ready; i++) ignore(rmw_serialized_message_fini(&s->buffers[i]));
  if (s->stage >= 4) ignore(rcl_wait_set_fini(&s->wait_set));
  if (s->stage >= 3) ignore(rcl_guard_condition_fini(&s->interrupt));
  if (s->stage >= 2) ignore(rcl_subscription_fini(&s->subscription, &shared.node));
  if (s->stage >= 1) leave_node();
  rcl_reset_error();
  free(s);
}

// The quality of service: keep-last history of `depth`, reliable or best effort, and either
// volatile or transient local (latched: late subscribers get the last `depth` messages).
static rmw_qos_profile_t qos(size_t depth, int reliable, int transient_local) {
  rmw_qos_profile_t qos = rmw_qos_profile_default;
  qos.history = RMW_QOS_POLICY_HISTORY_KEEP_LAST;
  qos.depth = depth;
  qos.reliability =
      reliable ? RMW_QOS_POLICY_RELIABILITY_RELIABLE : RMW_QOS_POLICY_RELIABILITY_BEST_EFFORT;
  qos.durability = transient_local ? RMW_QOS_POLICY_DURABILITY_TRANSIENT_LOCAL
                                   : RMW_QOS_POLICY_DURABILITY_VOLATILE;
  return qos;
}

// Open a subscription to `topic` with the quality of service that `qos` describes.
// Return NULL and describe the problem in `error` if it cannot be opened.
raio_ros_subscription *raio_ros_open(const char *node_name, const char *topic, const char *type,
                                     size_t depth, int reliable, int transient_local, char *error,
                                     size_t size) {
  const rosidl_message_type_support_t *type_support = load_type_support(type, error, size);
  if (type_support == NULL) return NULL;
  raio_ros_subscription *s = calloc(1, sizeof *s);
  rcl_allocator_t allocator = rcutils_get_default_allocator();

  if (join_node(node_name, error, size) != 0) {
    raio_ros_close(s);
    return NULL;
  }
  s->stage = 1;

  s->subscription = rcl_get_zero_initialized_subscription();
  rcl_subscription_options_t options = rcl_subscription_get_default_options();
  options.qos = qos(depth, reliable, transient_local);
  if (rcl_subscription_init(&s->subscription, &shared.node, type_support, topic, &options) !=
      RCL_RET_OK) {
    set_error(error, size, "cannot subscribe");
    raio_ros_close(s);
    return NULL;
  }
  s->stage = 2;

  s->interrupt = rcl_get_zero_initialized_guard_condition();
  if (rcl_guard_condition_init(&s->interrupt, &shared.context,
                               rcl_guard_condition_get_default_options()) != RCL_RET_OK) {
    set_error(error, size, "cannot create the guard condition");
    raio_ros_close(s);
    return NULL;
  }
  s->stage = 3;

  s->wait_set = rcl_get_zero_initialized_wait_set();
  if (rcl_wait_set_init(&s->wait_set, 1, 1, 0, 0, 0, 0, &shared.context, allocator) !=
      RCL_RET_OK) {
    set_error(error, size, "cannot create the wait set");
    raio_ros_close(s);
    return NULL;
  }
  s->stage = 4;

  for (int i = 0; i <= RAIO_ROS_SLOTS; i++) {
    s->buffers[i] = rmw_get_zero_initialized_serialized_message();
    if (rmw_serialized_message_init(&s->buffers[i], 0, &allocator) != RMW_RET_OK) {
      snprintf(error, size, "cannot allocate the message buffers");
      raio_ros_close(s);
      return NULL;
    }
    s->buffers_ready = i + 1;
  }
  return s;
}

// The first buffer that is not on loan, or the scratch buffer if every one is.
static int free_buffer(raio_ros_subscription *s) {
  for (int i = 0; i < RAIO_ROS_SLOTS; i++) {
    int slot = (s->next + i) % RAIO_ROS_SLOTS;
    if (!atomic_load_explicit(&s->loaned[slot], memory_order_acquire)) return slot;
  }
  return RAIO_ROS_SLOTS;
}

// Take the next message, waiting up to `timeout_ns` for one, or not at all if it is 0. Return 1 and point `data` at its
// serialized bytes; 0 if none arrived in time; -1 on an error. `slot` is the loaned buffer,
// which stays valid until `raio_ros_release`, or -1 for the scratch buffer, which stays valid
// until the next take. Only one thread takes at a time.
int raio_ros_take(raio_ros_subscription *s, int64_t timeout_ns, int *slot, const uint8_t **data,
                  size_t *length, char *error, size_t size) {
  for (int attempt = 0; attempt < 2; attempt++) {
    int buffer = free_buffer(s);
    rcl_serialized_message_t *message = &s->buffers[buffer];
    rcl_ret_t ret = rcl_take_serialized_message(&s->subscription, message, NULL, NULL);
    if (ret == RCL_RET_OK) {
      *data = message->buffer;
      *length = message->buffer_length;
      if (buffer == RAIO_ROS_SLOTS) {
        *slot = -1;
      } else {
        atomic_store_explicit(&s->loaned[buffer], 1, memory_order_release);
        s->next = (buffer + 1) % RAIO_ROS_SLOTS;
        *slot = buffer;
      }
      return 1;
    }
    if (ret != RCL_RET_SUBSCRIPTION_TAKE_FAILED) {
      set_error(error, size, "cannot take a message");
      return -1;
    }
    if (attempt == 1 || timeout_ns == 0) return 0;
    if (rcl_wait_set_clear(&s->wait_set) != RCL_RET_OK ||
        rcl_wait_set_add_subscription(&s->wait_set, &s->subscription, NULL) != RCL_RET_OK ||
        rcl_wait_set_add_guard_condition(&s->wait_set, &s->interrupt, NULL) != RCL_RET_OK) {
      set_error(error, size, "cannot wait");
      return -1;
    }
    ret = rcl_wait(&s->wait_set, timeout_ns);
    if (ret == RCL_RET_TIMEOUT) return 0;
    if (ret != RCL_RET_OK) {
      set_error(error, size, "cannot wait");
      return -1;
    }
  }
  return 0;
}

// End a take that is waiting, from any thread; it returns 0 as if it had timed out.
void raio_ros_interrupt(raio_ros_subscription *s) {
  ignore(rcl_trigger_guard_condition(&s->interrupt));
}

// Return a loaned buffer, from any thread; the next takes may reuse it.
void raio_ros_release(raio_ros_subscription *s, int slot) {
  atomic_store_explicit(&s->loaned[slot], 0, memory_order_release);
}

// Have the middleware call `callback(user_data, count)` from its own thread when messages
// arrive, or stop calling it if `callback` is NULL; once this returns NULL, no call is running.
// Return 1 if set, 0 if the middleware does not support it, -1 on another error.
int raio_ros_on_message(raio_ros_subscription *s, rcl_event_callback_t callback,
                        const void *user_data, char *error, size_t size) {
  rcl_ret_t ret = rcl_subscription_set_on_new_message_callback(&s->subscription, callback,
                                                               user_data);
  if (ret == RCL_RET_OK) return 1;
  if (ret == RCL_RET_UNSUPPORTED) {
    rcl_reset_error();
    return 0;
  }
  set_error(error, size, "cannot set the message callback");
  return -1;
}

typedef struct raio_ros_publisher {
  rcl_publisher_t publisher;
  int stage;  // 1: joined the node, 2: has a publisher.
} raio_ros_publisher;

void raio_ros_publisher_close(raio_ros_publisher *p) {
  if (p == NULL) return;
  if (p->stage >= 2) ignore(rcl_publisher_fini(&p->publisher, &shared.node));
  if (p->stage >= 1) leave_node();
  rcl_reset_error();
  free(p);
}

// Open a publisher of serialized messages on `topic`, with the quality of service of `qos`.
// Return NULL and describe the problem in `error` if it cannot be opened.
raio_ros_publisher *raio_ros_publisher_open(const char *node_name, const char *topic,
                                            const char *type, size_t depth, int reliable,
                                            int transient_local, char *error, size_t size) {
  const rosidl_message_type_support_t *type_support = load_type_support(type, error, size);
  if (type_support == NULL) return NULL;
  raio_ros_publisher *p = calloc(1, sizeof *p);
  if (join_node(node_name, error, size) != 0) {
    raio_ros_publisher_close(p);
    return NULL;
  }
  p->stage = 1;
  p->publisher = rcl_get_zero_initialized_publisher();
  rcl_publisher_options_t options = rcl_publisher_get_default_options();
  options.qos = qos(depth, reliable, transient_local);
  if (rcl_publisher_init(&p->publisher, &shared.node, type_support, topic, &options) !=
      RCL_RET_OK) {
    set_error(error, size, "cannot advertise");
    raio_ros_publisher_close(p);
    return NULL;
  }
  p->stage = 2;
  return p;
}

// Publish `length` serialized bytes, from any thread, without copying them first.
// Return 0, or -1 and describe the problem in `error`.
int raio_ros_publish(raio_ros_publisher *p, const uint8_t *data, size_t length, char *error,
                     size_t size) {
  // rmw reads the buffer and neither keeps nor frees it.
  rcl_serialized_message_t message = rmw_get_zero_initialized_serialized_message();
  message.buffer = (uint8_t *)data;
  message.buffer_length = length;
  message.buffer_capacity = length;
  message.allocator = rcutils_get_default_allocator();
  if (rcl_publish_serialized_message(&p->publisher, &message, NULL) != RCL_RET_OK) {
    set_error(error, size, "cannot publish");
    return -1;
  }
  return 0;
}

// How many subscriptions match the publisher, or -1 if that cannot be told.
long raio_ros_subscribers(raio_ros_publisher *p) {
  size_t count = 0;
  if (rcl_publisher_get_subscription_count(&p->publisher, &count) != RCL_RET_OK) {
    rcl_reset_error();
    return -1;
  }
  return (long)count;
}

// Wait up to `timeout_ns` until every matched subscription acknowledged what was published.
// Return 1 when acknowledged, 0 on timeout, -2 if the middleware cannot tell, -1 on an error.
int raio_ros_wait_for_acked(raio_ros_publisher *p, int64_t timeout_ns, char *error, size_t size) {
  rcl_ret_t ret = rcl_publisher_wait_for_all_acked(&p->publisher, timeout_ns);
  if (ret == RCL_RET_OK) return 1;
  if (ret == RCL_RET_TIMEOUT) return 0;
  if (ret == RCL_RET_UNSUPPORTED) {
    rcl_reset_error();
    return -2;
  }
  set_error(error, size, "cannot wait for acknowledgements");
  return -1;
}
