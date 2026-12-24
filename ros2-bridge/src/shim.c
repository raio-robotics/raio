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
#include <rcl/error_handling.h>
#include <rcl/rcl.h>
#include <rcl/wait.h>
#include <rmw/rmw.h>
#include <rmw/serialized_message.h>
#include <rosidl_runtime_c/message_type_support_struct.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define RAIO_ROS_SLOTS 8

// The process's ROS context and node, and how many subscriptions and publishers use them. `lock`
// also serializes creating and destroying subscriptions and publishers, because rcl's per-node type
// cache, which they update, has no lock of its own.
static struct {
  pthread_mutex_t lock;
  int user_count;
  rcl_context_t context;
  rcl_node_t node;
} process_node = {.lock = PTHREAD_MUTEX_INITIALIZER};

typedef struct raio_ros_subscription {
  rcl_subscription_t rcl_subscription;
  rcl_guard_condition_t interrupt_guard;  // Ends a waiting take early, for `raio_ros_interrupt`.
  rcl_wait_set_t wait_set;
  // RAIO_ROS_SLOTS loanable buffers, then the scratch buffer.
  rcl_serialized_message_t message_buffers[RAIO_ROS_SLOTS + 1];
  atomic_int is_loaned[RAIO_ROS_SLOTS];
  int next_buffer;         // The buffer to try first at the next take.
  int ready_buffer_count;  // How many buffers `raio_ros_open` initialized.
  int opened_stage;  // How far `raio_ros_open` got, so that `raio_ros_close` undoes only that.
                     // 1: joined the node, 2: subscribed, 3: can be interrupted, 4: has a wait set.
} raio_ros_subscription;

static void set_error(char *error_buffer, size_t error_size, const char *failure) {
  snprintf(error_buffer, error_size, "%s: %s", failure, rcl_get_error_string().str);
  rcl_reset_error();
}

// "sensor_msgs/msg/Image" -> the C type support of sensor_msgs/msg/Image.
static const rosidl_message_type_support_t *load_type_support(const char *message_type,
                                                              char *error_buffer,
                                                              size_t error_size) {
  char package_name[256], type_name[256];
  if (sscanf(message_type, "%255[^/]/msg/%255s", package_name, type_name) != 2) {
    snprintf(error_buffer, error_size, "%s is not a message type such as sensor_msgs/msg/Image",
             message_type);
    return NULL;
  }
  char library_name[600], symbol_name[700];
  snprintf(library_name, sizeof library_name, "lib%s__rosidl_typesupport_c.so", package_name);
  snprintf(symbol_name, sizeof symbol_name,
           "rosidl_typesupport_c__get_message_type_support_handle__%s__msg__%s", package_name,
           type_name);
  // The library stays loaded for the life of the process, as its type support must.
  void *library_handle = dlopen(library_name, RTLD_NOW | RTLD_GLOBAL);
  if (library_handle == NULL) {
    snprintf(error_buffer, error_size, "cannot load %s: %s", library_name, dlerror());
    return NULL;
  }
  typedef const rosidl_message_type_support_t *(*type_support_getter)(void);
  type_support_getter get_type_support = (type_support_getter)dlsym(library_handle, symbol_name);
  if (get_type_support == NULL) {
    snprintf(error_buffer, error_size, "%s has no message type %s", library_name, message_type);
    return NULL;
  }
  return get_type_support();
}

// Cleanup cannot do anything about a failure, so its results are discarded on purpose.
static void discard_result(int result) { (void)result; }

// Use the process's ROS node, creating it (named `node_name`) if no subscription or publisher has.
// Return 0, or -1 and describe the problem in `error_buffer`.
static int join_node(const char *node_name, char *error_buffer, size_t error_size) {
  pthread_mutex_lock(&process_node.lock);
  int result = 0;
  if (process_node.user_count == 0) {
    rcl_init_options_t init_options = rcl_get_zero_initialized_init_options();
    rcl_node_options_t node_options = rcl_node_get_default_options();
    process_node.context = rcl_get_zero_initialized_context();
    process_node.node = rcl_get_zero_initialized_node();
    if (rcl_init_options_init(&init_options, rcutils_get_default_allocator()) != RCL_RET_OK) {
      set_error(error_buffer, error_size, "cannot initialize ROS options");
      result = -1;
    } else {
      rcl_ret_t rcl_result = rcl_init(0, NULL, &init_options, &process_node.context);
      discard_result(rcl_init_options_fini(&init_options));
      if (rcl_result != RCL_RET_OK) {
        set_error(error_buffer, error_size, "cannot initialize ROS");
        result = -1;
      } else if (rcl_node_init(&process_node.node, node_name, "", &process_node.context,
                               &node_options) != RCL_RET_OK) {
        set_error(error_buffer, error_size, "cannot create the ROS node");
        discard_result(rcl_shutdown(&process_node.context));
        discard_result(rcl_context_fini(&process_node.context));
        result = -1;
      }
    }
  }
  if (result == 0) process_node.user_count++;
  pthread_mutex_unlock(&process_node.lock);
  return result;
}

// Stop using the process's ROS node; the last subscription to leave destroys it.
static void leave_node(void) {
  pthread_mutex_lock(&process_node.lock);
  if (--process_node.user_count == 0) {
    discard_result(rcl_node_fini(&process_node.node));
    discard_result(rcl_shutdown(&process_node.context));
    discard_result(rcl_context_fini(&process_node.context));
  }
  pthread_mutex_unlock(&process_node.lock);
}

void raio_ros_close(raio_ros_subscription *subscription) {
  if (subscription == NULL) return;
  for (int i = 0; i < subscription->ready_buffer_count; i++)
    discard_result(rmw_serialized_message_fini(&subscription->message_buffers[i]));
  if (subscription->opened_stage >= 4) discard_result(rcl_wait_set_fini(&subscription->wait_set));
  if (subscription->opened_stage >= 3)
    discard_result(rcl_guard_condition_fini(&subscription->interrupt_guard));
  if (subscription->opened_stage >= 2) {
    pthread_mutex_lock(&process_node.lock);
    discard_result(rcl_subscription_fini(&subscription->rcl_subscription, &process_node.node));
    pthread_mutex_unlock(&process_node.lock);
  }
  if (subscription->opened_stage >= 1) leave_node();
  rcl_reset_error();
  free(subscription);
}

// The quality of service: keep-last history of `depth`, reliable or best effort, and either
// volatile or transient local (latched: late subscribers get the last `depth` messages).
static rmw_qos_profile_t qos_profile(size_t depth, int reliable, int transient_local) {
  rmw_qos_profile_t requested_qos = rmw_qos_profile_default;
  requested_qos.history = RMW_QOS_POLICY_HISTORY_KEEP_LAST;
  requested_qos.depth = depth;
  requested_qos.reliability =
      reliable ? RMW_QOS_POLICY_RELIABILITY_RELIABLE : RMW_QOS_POLICY_RELIABILITY_BEST_EFFORT;
  requested_qos.durability = transient_local ? RMW_QOS_POLICY_DURABILITY_TRANSIENT_LOCAL
                                             : RMW_QOS_POLICY_DURABILITY_VOLATILE;
  return requested_qos;
}

// Open a subscription to `topic` with the quality of service that `qos_profile` describes.
// Return NULL and describe the problem in `error_buffer` if it cannot be opened.
raio_ros_subscription *raio_ros_open(const char *node_name, const char *topic,
                                     const char *message_type, size_t depth, int reliable,
                                     int transient_local, char *error_buffer, size_t error_size) {
  const rosidl_message_type_support_t *type_support =
      load_type_support(message_type, error_buffer, error_size);
  if (type_support == NULL) return NULL;
  raio_ros_subscription *subscription = calloc(1, sizeof *subscription);
  if (subscription == NULL) {
    snprintf(error_buffer, error_size, "cannot allocate the subscription");
    return NULL;
  }
  rcl_allocator_t allocator = rcutils_get_default_allocator();

  if (join_node(node_name, error_buffer, error_size) != 0) {
    raio_ros_close(subscription);
    return NULL;
  }
  subscription->opened_stage = 1;

  subscription->rcl_subscription = rcl_get_zero_initialized_subscription();
  rcl_subscription_options_t options = rcl_subscription_get_default_options();
  options.qos = qos_profile(depth, reliable, transient_local);
  pthread_mutex_lock(&process_node.lock);
  rcl_ret_t init_result = rcl_subscription_init(&subscription->rcl_subscription, &process_node.node,
                                                type_support, topic, &options);
  pthread_mutex_unlock(&process_node.lock);
  if (init_result != RCL_RET_OK) {
    set_error(error_buffer, error_size, "cannot subscribe");
    raio_ros_close(subscription);
    return NULL;
  }
  subscription->opened_stage = 2;

  subscription->interrupt_guard = rcl_get_zero_initialized_guard_condition();
  if (rcl_guard_condition_init(&subscription->interrupt_guard, &process_node.context,
                               rcl_guard_condition_get_default_options()) != RCL_RET_OK) {
    set_error(error_buffer, error_size, "cannot create the guard condition");
    raio_ros_close(subscription);
    return NULL;
  }
  subscription->opened_stage = 3;

  subscription->wait_set = rcl_get_zero_initialized_wait_set();
  if (rcl_wait_set_init(&subscription->wait_set, 1, 1, 0, 0, 0, 0, &process_node.context,
                        allocator) != RCL_RET_OK) {
    set_error(error_buffer, error_size, "cannot create the wait set");
    raio_ros_close(subscription);
    return NULL;
  }
  subscription->opened_stage = 4;

  for (int i = 0; i <= RAIO_ROS_SLOTS; i++) {
    subscription->message_buffers[i] = rmw_get_zero_initialized_serialized_message();
    if (rmw_serialized_message_init(&subscription->message_buffers[i], 0, &allocator) !=
        RMW_RET_OK) {
      snprintf(error_buffer, error_size, "cannot allocate the message buffers");
      raio_ros_close(subscription);
      return NULL;
    }
    subscription->ready_buffer_count = i + 1;
  }
  return subscription;
}

// The first buffer that is not on loan, or the scratch buffer if every one is.
static int first_free_buffer(raio_ros_subscription *subscription) {
  for (int i = 0; i < RAIO_ROS_SLOTS; i++) {
    int slot = (subscription->next_buffer + i) % RAIO_ROS_SLOTS;
    if (!atomic_load_explicit(&subscription->is_loaned[slot], memory_order_acquire)) return slot;
  }
  return RAIO_ROS_SLOTS;
}

// Take the next message, waiting up to `timeout_ns` for one, or not at all if it is 0. Return 1 and
// point `message_data` at its serialized bytes; 0 if none arrived in time; -1 on an error. `slot`
// is the loaned buffer, which stays valid until `raio_ros_release`, or -1 for the scratch buffer,
// which stays valid until the next take. Only one thread takes at a time.
int raio_ros_take(raio_ros_subscription *subscription, int64_t timeout_ns, int *slot,
                  const uint8_t **message_data, size_t *message_length, char *error_buffer,
                  size_t error_size) {
  for (int attempt = 0; attempt < 2; attempt++) {
    int buffer_index = first_free_buffer(subscription);
    rcl_serialized_message_t *message = &subscription->message_buffers[buffer_index];
    rcl_ret_t rcl_result =
        rcl_take_serialized_message(&subscription->rcl_subscription, message, NULL, NULL);
    if (rcl_result == RCL_RET_OK) {
      *message_data = message->buffer;
      *message_length = message->buffer_length;
      if (buffer_index == RAIO_ROS_SLOTS) {
        *slot = -1;
      } else {
        atomic_store_explicit(&subscription->is_loaned[buffer_index], 1, memory_order_release);
        subscription->next_buffer = (buffer_index + 1) % RAIO_ROS_SLOTS;
        *slot = buffer_index;
      }
      return 1;
    }
    if (rcl_result != RCL_RET_SUBSCRIPTION_TAKE_FAILED) {
      set_error(error_buffer, error_size, "cannot take a message");
      return -1;
    }
    if (attempt == 1 || timeout_ns == 0) return 0;
    if (rcl_wait_set_clear(&subscription->wait_set) != RCL_RET_OK ||
        rcl_wait_set_add_subscription(&subscription->wait_set, &subscription->rcl_subscription,
                                      NULL) != RCL_RET_OK ||
        rcl_wait_set_add_guard_condition(&subscription->wait_set, &subscription->interrupt_guard,
                                         NULL) != RCL_RET_OK) {
      set_error(error_buffer, error_size, "cannot wait");
      return -1;
    }
    rcl_result = rcl_wait(&subscription->wait_set, timeout_ns);
    if (rcl_result == RCL_RET_TIMEOUT) return 0;
    if (rcl_result != RCL_RET_OK) {
      set_error(error_buffer, error_size, "cannot wait");
      return -1;
    }
    // rcl_wait leaves only the ready entries; an interrupt ends the take even if a message came.
    if (subscription->wait_set.guard_conditions[0] != NULL) return 0;
  }
  return 0;
}

// End a take that is waiting, from any thread; it returns 0 as if it had timed out.
void raio_ros_interrupt(raio_ros_subscription *subscription) {
  discard_result(rcl_trigger_guard_condition(&subscription->interrupt_guard));
}

// Return a loaned buffer, from any thread; the next takes may reuse it.
void raio_ros_release(raio_ros_subscription *subscription, int slot) {
  atomic_store_explicit(&subscription->is_loaned[slot], 0, memory_order_release);
}

// Have the middleware call `callback(user_data, count)` from its own thread when messages
// arrive, or stop calling it if `callback` is NULL; once this returns NULL, no call is running.
// Return 1 if set, 0 if the middleware does not support it, -1 on another error.
int raio_ros_on_message(raio_ros_subscription *subscription, rcl_event_callback_t callback,
                        const void *user_data, char *error_buffer, size_t error_size) {
  rcl_ret_t rcl_result = rcl_subscription_set_on_new_message_callback(
      &subscription->rcl_subscription, callback, user_data);
  if (rcl_result == RCL_RET_OK) return 1;
  if (rcl_result == RCL_RET_UNSUPPORTED) {
    rcl_reset_error();
    return 0;
  }
  set_error(error_buffer, error_size, "cannot set the message callback");
  return -1;
}

typedef struct raio_ros_publisher {
  rcl_publisher_t rcl_publisher;
  int opened_stage;  // 1: joined the node, 2: has a publisher.
} raio_ros_publisher;

void raio_ros_publisher_close(raio_ros_publisher *publisher) {
  if (publisher == NULL) return;
  if (publisher->opened_stage >= 2) {
    pthread_mutex_lock(&process_node.lock);
    discard_result(rcl_publisher_fini(&publisher->rcl_publisher, &process_node.node));
    pthread_mutex_unlock(&process_node.lock);
  }
  if (publisher->opened_stage >= 1) leave_node();
  rcl_reset_error();
  free(publisher);
}

// Open a publisher of serialized messages on `topic`, with the quality of service that
// `qos_profile` describes. Return NULL and describe the problem in `error_buffer` if it cannot be
// opened.
raio_ros_publisher *raio_ros_publisher_open(const char *node_name, const char *topic,
                                            const char *message_type, size_t depth, int reliable,
                                            int transient_local, char *error_buffer,
                                            size_t error_size) {
  const rosidl_message_type_support_t *type_support =
      load_type_support(message_type, error_buffer, error_size);
  if (type_support == NULL) return NULL;
  raio_ros_publisher *publisher = calloc(1, sizeof *publisher);
  if (publisher == NULL) {
    snprintf(error_buffer, error_size, "cannot allocate the publisher");
    return NULL;
  }
  if (join_node(node_name, error_buffer, error_size) != 0) {
    raio_ros_publisher_close(publisher);
    return NULL;
  }
  publisher->opened_stage = 1;
  publisher->rcl_publisher = rcl_get_zero_initialized_publisher();
  rcl_publisher_options_t options = rcl_publisher_get_default_options();
  options.qos = qos_profile(depth, reliable, transient_local);
  pthread_mutex_lock(&process_node.lock);
  rcl_ret_t init_result = rcl_publisher_init(&publisher->rcl_publisher, &process_node.node,
                                             type_support, topic, &options);
  pthread_mutex_unlock(&process_node.lock);
  if (init_result != RCL_RET_OK) {
    set_error(error_buffer, error_size, "cannot advertise");
    raio_ros_publisher_close(publisher);
    return NULL;
  }
  publisher->opened_stage = 2;
  return publisher;
}

// Publish `message_length` serialized bytes, from any thread, without copying them first.
// Return 0, or -1 and describe the problem in `error_buffer`.
int raio_ros_publish(raio_ros_publisher *publisher, const uint8_t *message_data,
                     size_t message_length, char *error_buffer, size_t error_size) {
  // rmw reads the buffer and neither keeps nor frees it.
  rcl_serialized_message_t message = rmw_get_zero_initialized_serialized_message();
  message.buffer = (uint8_t *)message_data;
  message.buffer_length = message_length;
  message.buffer_capacity = message_length;
  message.allocator = rcutils_get_default_allocator();
  if (rcl_publish_serialized_message(&publisher->rcl_publisher, &message, NULL) != RCL_RET_OK) {
    set_error(error_buffer, error_size, "cannot publish");
    return -1;
  }
  return 0;
}

// How many subscriptions match the publisher, or -1 if that cannot be told.
long raio_ros_subscribers(raio_ros_publisher *publisher) {
  size_t subscription_count = 0;
  if (rcl_publisher_get_subscription_count(&publisher->rcl_publisher, &subscription_count) !=
      RCL_RET_OK) {
    rcl_reset_error();
    return -1;
  }
  return (long)subscription_count;
}

// Wait up to `timeout_ns` until every matched subscription acknowledged what was published.
// Return 1 when acknowledged, 0 on timeout, -2 if the middleware cannot tell, -1 on an error.
int raio_ros_wait_for_acked(raio_ros_publisher *publisher, int64_t timeout_ns, char *error_buffer,
                            size_t error_size) {
  // rmw_zenoh_cpp (Jazzy) reports success without waiting, so its success would confirm nothing.
  if (strcmp(rmw_get_implementation_identifier(), "rmw_zenoh_cpp") == 0) return -2;
  rcl_ret_t rcl_result = rcl_publisher_wait_for_all_acked(&publisher->rcl_publisher, timeout_ns);
  if (rcl_result == RCL_RET_OK) return 1;
  if (rcl_result == RCL_RET_TIMEOUT) return 0;
  if (rcl_result == RCL_RET_UNSUPPORTED) {
    rcl_reset_error();
    return -2;
  }
  set_error(error_buffer, error_size, "cannot wait for acknowledgements");
  return -1;
}
