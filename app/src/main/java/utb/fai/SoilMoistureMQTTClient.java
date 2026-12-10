package utb.fai;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallbackExtended;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;

import utb.fai.API.HumiditySensor;
import utb.fai.API.IrrigationSystem;
import utb.fai.Types.FaultType;

/**
 * Trida MQTT klienta pro mereni vhlkosti pudy a rizeni zavlazovaciho systemu.
 *
 * V teto tride implementuje MQTT klienta
 */
public class SoilMoistureMQTTClient {

    private static final long HUMIDITY_PERIOD_S = 10;

    private static final long IRRIGATION_DURATION_S = 30;

    // MQTT klient pro komunikaci s brokerem
    private MqttClient client;

    // API pro senzory a zavlazovaci system
    private HumiditySensor humiditySensor;
    private IrrigationSystem irrigationSystem;

    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();

    private ScheduledFuture<?> irrigationTimer;

    /**
     * Vytvori instacni tridy MQTT klienta pro mereni vhlkosti pudy a rizeni
     * zavlazovaciho systemu
     *
     * @param sensor     Senzor vlhkosti
     * @param irrigation Zarizeni pro zavlahu pudy
     */
    public SoilMoistureMQTTClient(HumiditySensor sensor, IrrigationSystem irrigation) {
        this.humiditySensor = sensor;
        this.irrigationSystem = irrigation;
    }

    /**
     * Metoda pro spusteni klienta
     */
    public void start() {
        try {
            client = new MqttClient(Config.BROKER, Config.CLIENT_ID, new MemoryPersistence());

            MqttConnectOptions options = new MqttConnectOptions();
            options.setCleanSession(false);
            options.setAutomaticReconnect(true);

            client.setCallback(new MqttCallbackExtended() {
                @Override
                public void connectComplete(boolean reconnect, String serverURI) {
                    if (reconnect) {
                        subscribe();
                    }
                }

                @Override
                public void connectionLost(Throwable cause) {
                    System.err.println("MQTT connection lost: " + cause);
                }

                @Override
                public void messageArrived(String topic, MqttMessage message) {
                    String command = new String(message.getPayload(), StandardCharsets.UTF_8).trim();
                    executor.execute(() -> handleCommand(command));
                }

                @Override
                public void deliveryComplete(IMqttDeliveryToken token) {
                }
            });

            client.connect(options);
            subscribe();

            executor.scheduleAtFixedRate(() -> {
                try {
                    sendHumidity();
                } catch (RuntimeException e) {
                    System.err.println("Periodic humidity report failed: " + e);
                }
            }, 0, HUMIDITY_PERIOD_S, TimeUnit.SECONDS);
        } catch (MqttException e) {
            System.err.println("Failed to start MQTT client: " + e);
            executor.shutdownNow();
        }
    }

    private void subscribe() {
        try {
            client.subscribe(Config.TOPIC_IN, 1);
        } catch (MqttException e) {
            System.err.println("Failed to subscribe to " + Config.TOPIC_IN + ": " + e);
        }
    }

    private void handleCommand(String command) {
        switch (command) {
            case Config.REQUEST_GET_HUMIDITY:
                sendHumidity();
                break;
            case Config.REQUEST_GET_STATUS:
                sendStatus();
                break;
            case Config.REQUEST_START_IRRIGATION:
                startIrrigation();
                break;
            case Config.REQUEST_STOP_IRRIGATION:
                stopIrrigation();
                break;
            default:
                break;
        }
    }

    private void sendHumidity() {
        float value = humiditySensor.readRAWValue();
        if (humiditySensor.hasFault()) {
            sendFault(FaultType.HUMIDITY_SENSOR_FAULT);
            return;
        }
        publish(Config.RESPONSE_HUMIDITY + ";" + value);
    }

    private void sendStatus() {
        publish(Config.RESPONSE_STATUS + ";" + (irrigationSystem.isActive() ? "irrigation_on" : "irrigation_off"));
    }

    private void startIrrigation() {
        if (!irrigationSystem.isActive()) {
            irrigationSystem.activate();
            if (irrigationSystem.hasFault() || !irrigationSystem.isActive()) {
                sendFault(FaultType.IRRIGATION_SYSTEM_FAULT);
                return;
            }
        }
        cancelIrrigationTimer();
        irrigationTimer = executor.schedule(this::stopIrrigation, IRRIGATION_DURATION_S, TimeUnit.SECONDS);
        sendStatus();
    }

    private void stopIrrigation() {
        cancelIrrigationTimer();
        if (irrigationSystem.isActive()) {
            irrigationSystem.deactivate();
            if (irrigationSystem.hasFault() || irrigationSystem.isActive()) {
                sendFault(FaultType.IRRIGATION_SYSTEM_FAULT);
                return;
            }
        }
        sendStatus();
    }

    private void cancelIrrigationTimer() {
        if (irrigationTimer != null) {
            irrigationTimer.cancel(false);
            irrigationTimer = null;
        }
    }

    private void sendFault(FaultType fault) {
        publish(Config.RESPONSE_FAULT + ";" + fault);
    }

    private void publish(String payload) {
        try {
            client.publish(Config.TOPIC_OUT, new MqttMessage(payload.getBytes(StandardCharsets.UTF_8)));
        } catch (MqttException e) {
            System.err.println("Failed to publish '" + payload + "': " + e);
        }
    }

}
