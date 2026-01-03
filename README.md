# Real-Microservice-SPRING-Auth-Service-
Car rental service application with entity, DTO, Controller, service, repository layer with different microservices along with authentication service and Kafka in spring ....????

Below is a complete, real-world Car Rental Service microservices architecture using
Spring Boot + Kafka + JWT Authentication, with Entity, DTO, Controller, Service, Repository layers.

This is industry-level and interview-ready.

🔷 Microservices Architecture (High Level)
[ API Gateway ]
       |
------------------------------------------------
|        |            |            |            |
Auth   User        Car Service   Booking      Payment
Service Service                   Service
                          |
                       Kafka
                   (event streaming)

🔐 1️⃣ AUTH SERVICE (JWT Authentication)
Responsibilities

User login / signup

Issue JWT token

Validate token

Auth Entity
@Entity
public class AuthUser {

    @Id
    @GeneratedValue
    private Long id;

    private String username;
    private String password;
    private String role;
}

Auth Repository
public interface AuthRepository extends JpaRepository<AuthUser, Long> {
    Optional<AuthUser> findByUsername(String username);
}

Auth Service
@Service
public class AuthService {

    @Autowired
    private AuthRepository repo;

    @Autowired
    private JwtUtil jwtUtil;

    public String login(String username, String password) {
        AuthUser user = repo.findByUsername(username)
                .orElseThrow(() -> new RuntimeException("User not found"));

        if (!password.equals(user.getPassword())) {
            throw new RuntimeException("Invalid password");
        }
        return jwtUtil.generateToken(username);
    }
}

Auth Controller
@RestController
@RequestMapping("/auth")
public class AuthController {

    @Autowired
    private AuthService authService;

    @PostMapping("/login")
    public String login(@RequestBody LoginDTO dto) {
        return authService.login(dto.getUsername(), dto.getPassword());
    }
}

🚗 2️⃣ CAR SERVICE (Car Inventory)
Car Entity
@Entity
public class Car {

    @Id
    @GeneratedValue
    private Long id;

    private String model;
    private String brand;
    private boolean available;
    private double pricePerDay;
}

Car Repository
public interface CarRepository extends JpaRepository<Car, Long> {
    List<Car> findByAvailableTrue();
}

Car Service
@Service
public class CarService {

    @Autowired
    private CarRepository repo;

    public List<Car> getAvailableCars() {
        return repo.findByAvailableTrue();
    }

    public void updateAvailability(Long carId, boolean status) {
        Car car = repo.findById(carId).orElseThrow();
        car.setAvailable(status);
        repo.save(car);
    }
}

Car Controller
@RestController
@RequestMapping("/cars")
public class CarController {

    @Autowired
    private CarService service;

    @GetMapping("/available")
    public List<Car> getCars() {
        return service.getAvailableCars();
    }
}

📦 3️⃣ BOOKING SERVICE (Core Business Logic)
Booking Entity
@Entity
public class Booking {

    @Id
    @GeneratedValue
    private Long id;

    private Long userId;
    private Long carId;
    private LocalDate startDate;
    private LocalDate endDate;
    private String status;
}

Booking DTO
public class BookingDTO {
    private Long userId;
    private Long carId;
    private LocalDate startDate;
    private LocalDate endDate;
}

Booking Repository
public interface BookingRepository extends JpaRepository<Booking, Long> {
}

Booking Service (Kafka Producer)
@Service
public class BookingService {

    @Autowired
    private BookingRepository repo;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    public Booking createBooking(BookingDTO dto) {

        Booking booking = new Booking();
        booking.setUserId(dto.getUserId());
        booking.setCarId(dto.getCarId());
        booking.setStartDate(dto.getStartDate());
        booking.setEndDate(dto.getEndDate());
        booking.setStatus("CREATED");

        Booking saved = repo.save(booking);

        kafkaTemplate.send("booking-topic", 
                "BOOKING_CREATED:" + saved.getId());

        return saved;
    }
}

Booking Controller
@RestController
@RequestMapping("/bookings")
public class BookingController {

    @Autowired
    private BookingService service;

    @PostMapping
    public Booking bookCar(@RequestBody BookingDTO dto) {
        return service.createBooking(dto);
    }
}

🧾 4️⃣ PAYMENT SERVICE (Kafka Consumer)
Kafka Listener
@Service
public class PaymentConsumer {

    @KafkaListener(topics = "booking-topic", groupId = "payment-group")
    public void consume(String message) {
        System.out.println("Payment Service received: " + message);
        // process payment
    }
}

📡 Kafka Configuration (All Services)
spring:
  kafka:
    bootstrap-servers: localhost:9092
    consumer:
      group-id: default-group
      auto-offset-reset: earliest

🔐 Security Flow (JWT)

User logs in → gets JWT

JWT sent in request header

Authorization: Bearer eyJhbGciOiJIUzI1NiJ9


API Gateway validates token

Request forwarded to microservices

🧠 Real-World Flow
User → Login → JWT
User → Search Cars
User → Book Car
Booking Service → Kafka Event
Payment Service → Payment Process
Car Service → Update availability
