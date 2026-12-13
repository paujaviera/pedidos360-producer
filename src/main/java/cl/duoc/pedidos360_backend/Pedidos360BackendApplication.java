package cl.duoc.pedidos360_backend;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class Pedidos360BackendApplication {

	public static void main(String[] args) {
		SpringApplication.run(Pedidos360BackendApplication.class, args);
	}

}
