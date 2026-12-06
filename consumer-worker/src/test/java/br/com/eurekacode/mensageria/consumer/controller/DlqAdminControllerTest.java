package br.com.eurekacode.mensageria.consumer.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import br.com.eurekacode.mensageria.consumer.service.DlqReprocessService;
import br.com.eurekacode.mensageria.consumer.service.DlqReprocessService.DlqReprocessResult;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.web.server.ResponseStatusException;

@ExtendWith(MockitoExtension.class)
class DlqAdminControllerTest {

    @Mock
    private DlqReprocessService dlqReprocessService;

    @InjectMocks
    private DlqAdminController controller;

    @Test
    void reprocessDelegaComMaxValido() {
        when(dlqReprocessService.reprocessar(5))
                .thenReturn(new DlqReprocessResult(1, List.of("k1"), 0L));
        DlqReprocessResult result = controller.reprocess(5);
        assertThat(result.reprocessed()).isEqualTo(1);
        verify(dlqReprocessService).reprocessar(5);
    }

    @Test
    void maxInvalidoLancaBadRequest() {
        assertThatThrownBy(() -> controller.reprocess(0)).isInstanceOf(ResponseStatusException.class);
        assertThatThrownBy(() -> controller.reprocess(101)).isInstanceOf(ResponseStatusException.class);
    }
}
