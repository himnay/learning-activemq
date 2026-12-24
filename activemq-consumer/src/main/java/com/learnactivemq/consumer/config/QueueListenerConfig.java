package com.learnactivemq.consumer.config;

import jakarta.jms.ConnectionFactory;
import org.springframework.boot.jms.ConnectionFactoryUnwrapper;
import org.springframework.boot.jms.autoconfigure.DefaultJmsListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jms.config.DefaultJmsListenerContainerFactory;

/**
 * The two listener container factories that Boot's default one does not cover.
 * The default factory is topic-mode (spring.jms.pub-sub-domain: true); queues
 * need a queue-mode factory, and the durable subscription needs a clientId.
 *
 * Both unwrap Boot's CachingConnectionFactory, as Boot does for its own default
 * factory: a listener container keeps its connection and consumers open itself,
 * and Spring advises against putting a second cache underneath it.
 */
@Configuration
public class QueueListenerConfig {

    /** JMS clientId of the durable subscriber's connection (half of the subscription's identity). */
    public static final String DURABLE_CLIENT_ID = "activemq-consumer";

    /** Queue mode. Each @JmsListener sets its own concurrency (app.listener.worker-concurrency). */
    @Bean
    public DefaultJmsListenerContainerFactory queueListenerFactory(
            ConnectionFactory connectionFactory,
            DefaultJmsListenerContainerFactoryConfigurer configurer) {
        DefaultJmsListenerContainerFactory factory = new DefaultJmsListenerContainerFactory();
        configurer.configure(factory, ConnectionFactoryUnwrapper.unwrapCaching(connectionFactory));
        factory.setPubSubDomain(false);
        return factory;
    }

    /**
     * Durable topic subscription. clientId + subscription name identify the
     * subscription on the broker, which stores the events published while this
     * consumer is offline and delivers them on reconnect.
     *
     * A clientId must be set before the connection starts, so this only works on
     * the unwrapped factory: the container then opens a connection of its own,
     * whereas the caching factory hands out one shared, already started connection.
     */
    @Bean
    public DefaultJmsListenerContainerFactory durableTopicListenerFactory(
            ConnectionFactory connectionFactory,
            DefaultJmsListenerContainerFactoryConfigurer configurer) {
        DefaultJmsListenerContainerFactory factory = new DefaultJmsListenerContainerFactory();
        configurer.configure(factory, ConnectionFactoryUnwrapper.unwrapCaching(connectionFactory));
        factory.setClientId(DURABLE_CLIENT_ID);
        factory.setPubSubDomain(true);
        factory.setSubscriptionDurable(true);
        return factory;
    }
}
