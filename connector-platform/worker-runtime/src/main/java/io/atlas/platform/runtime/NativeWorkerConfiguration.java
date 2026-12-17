package io.atlas.platform.runtime;

import io.atlas.platform.contracts.NativeAdapter;
import io.atlas.platform.contracts.NativeEventDecoder;
import org.springframework.beans.factory.ObjectProvider;
import io.atlas.platform.contracts.WorkerRoute;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;

@Configuration(proxyBeanMethods = false)
@Profile("native")
class NativeWorkerConfiguration {
    @Bean
    NativeEventLookup nativeEventLookup(WorkerLedger ledger) {
        return ledger::findEventBinding;
    }

    @Bean
    TargetRegistry targetRegistry(JdbcTemplate jdbc, WorkerRoute route, NativeAdapter<?> adapter) {
        return new TargetRegistry(jdbc, route, adapter);
    }

    @Bean
    NativeEventIngress nativeEventIngress(WorkerLedger ledger, ObjectProvider<NativeEventDecoder> decoder) {
        return new NativeEventIngress(ledger, decoder.getIfAvailable());
    }
}
