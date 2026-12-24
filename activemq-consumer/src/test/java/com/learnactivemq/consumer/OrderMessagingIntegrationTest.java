package com.learnactivemq.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mockingDetails;

import com.learnactivemq.common.config.JmsEventConverterConfig;
import com.learnactivemq.common.event.OrderCreatedEvent;
import com.learnactivemq.common.event.OrderQuoteReply;
import com.learnactivemq.common.event.OrderQuoteRequest;
import com.learnactivemq.consumer.config.QueueListenerConfig;
import com.learnactivemq.consumer.listener.DurableOrderListener;
import com.learnactivemq.consumer.listener.OrderCreatedEventListeners;
import com.learnactivemq.consumer.listener.OrderWorkerListeners;
import com.learnactivemq.consumer.support.FixtureLoader;
import jakarta.jms.ConnectionFactory;
import jakarta.jms.Message;
import jakarta.jms.TextMessage;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.RedeliveryPolicy;
import org.apache.activemq.command.ActiveMQTextMessage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.jms.config.JmsListenerEndpointRegistry;
import org.springframework.jms.core.JmsTemplate;
import org.springframework.jms.listener.DefaultMessageListenerContainer;
import org.springframework.jms.support.converter.MessageConversionException;
import org.springframework.jms.support.converter.MessageConverter;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import tools.jackson.databind.ObjectMapper;

/**
 * Sends messages (loaded from fixtures/order-messages-*.json) through an in-JVM
 * ActiveMQ broker to the app's real listeners. The order listeners only log, so
 * they are wrapped in Mockito spies that record each call; the quote listener is
 * checked through its replies.
 */
@SpringBootTest
@ActiveProfiles("test")
@Import(OrderMessagingIntegrationTest.TestSupportConfig.class)
class OrderMessagingIntegrationTest {

    /** The in-JVM broker has no broker/activemq.xml, so dead letters go to ActiveMQ's default queue. */
    private static final String DEFAULT_DLQ = "ActiveMQ.DLQ";

    @Autowired
    private JmsTemplate jmsTemplate;

    @Autowired
    @Qualifier("testQueueJmsTemplate")
    private JmsTemplate queueJmsTemplate;

    @Autowired
    private MessageConverter messageConverter;

    @Autowired
    private ObjectMapper objectMapper;

    @MockitoSpyBean
    private OrderCreatedEventListeners plainListener;

    @MockitoSpyBean
    private DurableOrderListener durableListener;

    @MockitoSpyBean
    private OrderWorkerListeners workerListeners;

    @Autowired
    private JmsListenerEndpointRegistry listenerRegistry;

    @Value("${app.topics.virtual-orders}")
    private String virtualOrdersTopic;

    @Value("${app.queues.quote}")
    private String quoteQueue;

    private FixtureLoader positiveFixtures;
    private FixtureLoader negativeFixtures;

    @BeforeEach
    void loadFixtures() {
        positiveFixtures = new FixtureLoader(objectMapper, "fixtures/order-messages-positive.json");
        negativeFixtures = new FixtureLoader(objectMapper, "fixtures/order-messages-negative.json");
    }

    @Test
    void everyOrderReachesBothTopicSubscribersAndExactlyOneWorker() {
        List<OrderCreatedEvent> events = orderEvents();

        events.forEach(event -> jmsTemplate.convertAndSend(virtualOrdersTopic, event));

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(eventsReceivedBy(plainListener)).containsExactlyInAnyOrderElementsOf(events);
            assertThat(eventsReceivedBy(durableListener)).containsExactlyInAnyOrderElementsOf(events);
            assertThat(eventsReceivedBy(workerListeners)).containsExactlyInAnyOrderElementsOf(events);
        });
    }

    @Test
    void durableSubscriberCatchesUpOnOrdersPublishedWhileItWasOffline() {
        List<OrderCreatedEvent> events = orderEvents();
        DefaultMessageListenerContainer durable = durableContainer();

        durable.shutdown();   // closes the connection; the subscription stays on the broker
        events.forEach(event -> jmsTemplate.convertAndSend(virtualOrdersTopic, event));
        await().atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> assertThat(eventsReceivedBy(plainListener)).hasSize(events.size()));
        assertThat(eventsReceivedBy(durableListener)).isEmpty();

        durable.initialize();
        durable.start();
        await().atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> assertThat(eventsReceivedBy(durableListener)).containsExactlyElementsOf(events));
    }

    @Test
    void failingOrder_isTriedFourTimesThenDeadLettered() throws Exception {
        OrderCreatedEvent event = orderEvents().getFirst();

        jmsTemplate.convertAndSend(virtualOrdersTopic, event, message -> {
            message.setIntProperty("seq", 10);
            return message;
        });

        Message deadLetter = queueJmsTemplate.receive(DEFAULT_DLQ);
        assertThat(deadLetter).as("dead-lettered message").isNotNull();
        assertThat(messageConverter.fromMessage(deadLetter)).isEqualTo(event);
        assertThat(eventsReceivedBy(workerListeners)).containsExactly(event, event, event, event);
    }

    @Test
    void messageNamingAClassInsteadOfATypeId_isRefused() throws Exception {
        TextMessage message = new ActiveMQTextMessage();
        message.setStringProperty(JmsEventConverterConfig.TYPE_ID_PROPERTY, "java.util.HashMap");
        message.setText("{}");

        assertThatThrownBy(() -> messageConverter.fromMessage(message))
                .isInstanceOf(MessageConversionException.class)
                .hasMessageContaining("not in the trusted packages");
    }

    @Test
    void quoteRequestsWithinApprovalLimit_areApprovedByTheRealListener() throws Exception {
        List<OrderQuoteRequest> requests = positiveFixtures.ofType("order-quote-request", OrderQuoteRequest.class);
        assertThat(requests).isNotEmpty();
        assertQuoteReplies(requests, true);
    }

    @Test
    void quoteRequestsExceedingApprovalLimit_areRejectedByTheRealListener() throws Exception {
        List<OrderQuoteRequest> requests = negativeFixtures.ofType("order-quote-request", OrderQuoteRequest.class);
        assertThat(requests).isNotEmpty();
        assertQuoteReplies(requests, false);
    }

    @Test
    void durableSubscriber_usesItsOwnClientIdAndTheAppRedeliveryPolicy() {
        DefaultMessageListenerContainer durable = durableContainer();

        assertThat(durable.getClientId()).isEqualTo(QueueListenerConfig.DURABLE_CLIENT_ID);
        assertThat(durable.isRunning()).isTrue();
        RedeliveryPolicy policy = ((ActiveMQConnectionFactory) durable.getConnectionFactory()).getRedeliveryPolicy();
        assertThat(policy.getMaximumRedeliveries()).isEqualTo(3);
        assertThat(policy.getInitialRedeliveryDelay()).isEqualTo(500);
        assertThat(policy.isUseExponentialBackOff()).isTrue();
    }

    private List<OrderCreatedEvent> orderEvents() {
        List<OrderCreatedEvent> events = positiveFixtures.ofType("order-created", OrderCreatedEvent.class);
        assertThat(events).isNotEmpty();
        return events;
    }

    private DefaultMessageListenerContainer durableContainer() {
        return listenerRegistry.getListenerContainers().stream()
                .map(DefaultMessageListenerContainer.class::cast)
                .filter(DefaultMessageListenerContainer::isSubscriptionDurable)
                .findFirst().orElseThrow();
    }

    /** The event argument of every call the listener has received in this test. */
    private static List<OrderCreatedEvent> eventsReceivedBy(Object listenerSpy) {
        return mockingDetails(listenerSpy).getInvocations().stream()
                .map(invocation -> invocation.<Object>getArgument(0))
                .filter(OrderCreatedEvent.class::isInstance)
                .map(OrderCreatedEvent.class::cast)
                .toList();
    }

    private void assertQuoteReplies(List<OrderQuoteRequest> requests, boolean expectedApproved) throws Exception {
        for (OrderQuoteRequest request : requests) {
            String correlationId = UUID.randomUUID().toString();

            Message reply = queueJmsTemplate.sendAndReceive(quoteQueue, session -> {
                Message message = messageConverter.toMessage(request, session);
                message.setJMSCorrelationID(correlationId);
                return message;
            });

            assertThat(reply).as("reply for product=%s", request.product()).isNotNull();
            assertThat(reply.getJMSCorrelationID()).isEqualTo(correlationId);

            OrderQuoteReply quoteReply = (OrderQuoteReply) messageConverter.fromMessage(reply);
            BigDecimal expectedTotal = request.unitPrice().multiply(BigDecimal.valueOf(request.quantity()));

            assertThat(quoteReply.totalPrice()).isEqualByComparingTo(expectedTotal);
            assertThat(quoteReply.approved()).as("approved for product=%s", request.product())
                    .isEqualTo(expectedApproved);
        }
    }

    @TestConfiguration
    static class TestSupportConfig {

        /**
         * Defining any JmsTemplate bean switches off Boot's auto-configured one
         * (@ConditionalOnMissingBean(JmsOperations)), so the topic-mode template
         * the app itself relies on must be redeclared here alongside the
         * queue-mode one the quote test needs — same trap the publisher module's
         * QueueJmsConfig documents.
         */
        @Bean
        @Primary
        JmsTemplate jmsTemplate(ConnectionFactory connectionFactory, MessageConverter messageConverter) {
            JmsTemplate template = new JmsTemplate(connectionFactory);
            template.setMessageConverter(messageConverter);
            template.setPubSubDomain(true);
            return template;
        }

        /** Queue-mode template for the quote request/reply test — the topic template above is pub-sub. */
        @Bean
        JmsTemplate testQueueJmsTemplate(ConnectionFactory connectionFactory, MessageConverter messageConverter) {
            JmsTemplate template = new JmsTemplate(connectionFactory);
            template.setMessageConverter(messageConverter);
            template.setPubSubDomain(false);
            template.setReceiveTimeout(5000);
            return template;
        }
    }
}
