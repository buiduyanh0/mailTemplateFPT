# Phân tích input param của các EventProcess

> Phạm vi: package `com.fis.notify.service.eventprocess.service` (15 bean xử lý event).
> Nguồn: đọc code trên branch `feature_login_mutil_customer` ngày 2026-12-18.
> Các mục ghi **[Inference]** là suy luận từ code, chưa chạy thử để xác nhận.

---

## 1. Luồng vào của event

```
Kafka topic ${application.topicFlowableSendNotify}  ─┐  KafkaSaveFlowConsumer (dedup theo transId)
REST POST /api/notify-events (@Valid)               ─┼─> NotifyEventService.save() ──> bảng notify_event (status = 'w')
KafkaUpdateNotificationsFromFlowableSagaService     ─┘
                                                           │
NotifyEventJobService / JobControls (scheduler)  <─────────┘
   BaseService sv = (BaseService) context.getBean(event.getEventType());
   sv.process(notifyEventDTO);
```

- `eventType` là **tên Spring bean** khai báo trong [ServiceConfig.java](../src/main/java/com/fis/notify/config/ServiceConfig.java). Giá trị không khớp bean nào → `NoSuchBeanDefinitionException` → event bị đánh dấu `f` (FAILURE).
- Job tách 2 nhóm:
  - `daily_alert`, `overdue_alert`, `duedate_alert`: query riêng ([NotifyEventJobService.java:172](../src/main/java/com/fis/notify/service/NotifyEventJobService.java:172)).
  - Các event còn lại: `run()` / `runLot()`.

### Tiền xử lý chung trong `NotifyEventService.save()` (áp dụng cho MỌI event)

| Field input | Xử lý |
|---|---|
| `content.envelopeInfo.id` | Nếu chứa `_subprocess_` thì cắt lấy phần trước. Dùng để round-robin `instId`, `workerId`. |
| `content.envelopeInfo.priorityMode` | Gán vào `event.priorityMode`. Rỗng → `high`. |
| `content.requesterInfo.email` | Gán vào `notify_event.created_by`. `requesterInfo` null → NPE, event không lưu được. |
| `transId` | Kafka consumer bỏ qua message nếu `transId` đã có trong `notify_event` hoặc `notify_event_log`. Thiếu `transId` thì không dedup. |
| `eventType`, `content` | `@NotNull` chỉ được kiểm tra ở REST (`@Valid`). Luồng Kafka không gọi validate. |

---

## 2. Cấu trúc payload chung

```text
NotifyEventDTO
├── eventType : String           (bắt buộc, = tên bean)
├── transId   : String           (dedup Kafka, lưu vào notification.transId)
└── content   : NotifyEventContent
    ├── envelopeInfo   : EnvelopeInfo
    ├── requesterInfo  : RequesterInfo
    └── recipientsInfo : List<RecipientInfo>
```

Các field `id`, `status`, `createdDate`, `order`, `countCheck`, `instId`, `workerId`, `orderInstaceNode`, `priorityMode` của `NotifyEventDTO` do server tự sinh/ghi đè. Riêng `createdDate` được `DailyAlert` đọc để tính kỳ nhắc.

### 2.1 `EnvelopeInfo` ([EnvelopeInfo.java](../src/main/java/com/fis/notify/domain/EnvelopeInfo.java))

| Field | Kiểu | Ý nghĩa / cách dùng |
|---|---|---|
| `id` | String | **Phải có tiền tố `sid_`**. Code gọi `id.substring(4)` để lấy envelopeId thật khi gọi envelope-service. Notification lưu `resourceId` = id đầy đủ (có `sid_`). |
| `name` | String | Tên tài liệu: `resourceName`, param `envName`, subject mail. |
| `status` | String | `processing` / `completed` / `rejected` / `voided` / `overdue` / `draft`. Ghi vào `notification.status` / `envelopeStatus`. |
| `custId` | Long | Chọn template mail (`pramsTemplate.custId`). Phần lớn event: null → `0`. |
| `envelopeType` | String | `main_process` / `sub_process`. Quyết định `findRqtNotification` tìm loại `SUB_ENVELOPE` hay `ENVELOPE`. |
| `priorityMode` | String | `high` / `medium` / `low`. |
| `ticketCreatedDate` | Instant | `createNotify()` copy vào từng recipient. |
| `roomId` | String | Chỉ index lên Elastic. |
| `cusProfileId` | String | Chỉ index lên Elastic. |
| `note` | String | Không event nào dùng. |

### 2.2 `RequesterInfo`

| Field | Ý nghĩa / cách dùng |
|---|---|
| `email` | Owner của notification `ENVELOPE`/`SUB_ENVELOPE`. Là khoá để tìm notification của requester (thiếu → lỗi `ERR_E04_NOTIFICATION_NOT_FOUND`). |
| `name` | Param `rqtName`. |
| `orgName` | Param `orgName`, phần cuối subject mail. |

### 2.3 `RecipientInfo` ([RecipientInfo.java](../src/main/java/com/fis/notify/domain/RecipientInfo.java))

| Field | Kiểu | Ý nghĩa / cách dùng |
|---|---|---|
| `id` | String | recipientId. Dùng để đối chiếu với envelope và tìm task. |
| `email`, `name`, `phone` | String | Người nhận. `phone` chỉ được forward sang excall. |
| `role` | String | `signer` / `reviewer` / `coordinator` / `consultant` / `stamper` / `cecaSeal` / `cecaStamp`. Quyết định prefix subject, `mailTo`, auto-sign. |
| `status` | String | `waiting` / `processing` / `accepted` / `rejected` / `overdue`. |
| `isSysUser` | boolean | `true` = user nội bộ → tạo task notification, SSE, link `/manage/task?id=`. |
| `isReplaced` | Boolean | Dùng ở nhóm replace/delegate/forward: `true` = người cũ, `false` = người mới. |
| `dueDate` | Date | Tính `dueDateLeft`. |
| `password`, `message`, `reason` | String | Đưa vào param mail. |
| `notifyTypes` | String | **Chuỗi JSON của mảng**, ví dụ `"[\"email_econtract\",\"recipient_finish_xyz\"]"`. Parse lỗi → list rỗng, không báo lỗi. |
| `inputSign`, `inputSignType` | Boolean / String | Ghi vào task notification. |
| `reminder`, `remindLater` | Boolean / Integer | Cấu hình nhắc ký (`daily_alert`). |
| `isSpecial` | Boolean (mặc định `false`) | Recipient "special": đổi `baseUrl`, mã hoá `envId`/`rcpId`. Khi bật `properties.specialEvr`, server tự tính lại. |
| `specialInfo` | SpecialPersonalDTO | Server gán khi `specialEvr` bật. Field có annotation `@Transient`. |
| `attrs` | Map | `recipient_started` đọc `addedByMail`, `addedByPhone`, `addedByName`. |
| `custId`, `orgIn` | Long / String | Chỉ dùng ghi activity log trong `recipient_started`. |
| `startedDate`, `timeAction` | Instant / ZonedDateTime | Server tự gán khi cập nhật notification. Input bị ghi đè. |
| `signTypes`, `dbSuffix`, `folderId`, `folderPath`, `partyName`, `partyId`, `contactId`, `isStep` | — | Không có logic nào đọc. Vẫn được lưu nguyên vào `notification.recipients` (DB + Elastic). |

> Lưu ý: `createNotify()` lưu **toàn bộ** list `recipientsInfo`. `updateRequesterNotification()` thay nguyên object recipient vào notification của requester. Vì vậy mọi field gửi lên đều được persist, kể cả field không có logic xử lý.

---

## 3. Bảng mapping eventType

| `eventType` (input) | Class | Job | `pramsTemplate.eventType` | Template mail | Gửi mail |
|---|---|---|---|---|---|
| `flow_started` | `FlowStart` | run | `flow_start` | `mail/flowstarted` | requester |
| `sub_flow_started` | `SubFlowStart` | run | — | — | không |
| `recipient_started` | `RecipientStart` | run | `recipient_start` | `mail/recipientstarted_1` | recipient (+ owner) |
| `recipient_finished` | `RecipientFinish` | run | `recipient_finish` | `mail/recipientfinish` | recipient (+ owner) |
| `flow_finished` | `FlowFinish` | run | `flow_finish` | `mail/flowfinished`, `mail/flowfinished_recipient`, `mail/flowfinished_recipient_cc` | requester, recipients, CC |
| `sub_flow_finished` | `SubFlowFinish` | run | — | — | không |
| `recipient_replaced` | `RecipientReplaced` | run | `recipient_replace` | `mail/recipientstarted_1` | recipient mới |
| `recipient_delegated` | `RecipientDelegate` | run | `recipient_delegate` | `mail/recipientdelegate` | recipient mới |
| `recipient_forwarded` | `RecipientForward` | run | `recipient_forward` | `mail/recipientforward` | recipient mới |
| `recipient_replaced_update` | `RecipientReplacedUpdate` | run | — | — | không |
| `recipient_overdue` | `RecipientOverdue` | run | — | — | **không làm gì** (xem 5.11) |
| `daily_alert` | `DailyAlert` | alert | `daily_alert` | `mail/dailyalert`, `mail/recipientstarted_1` (special) | recipients |
| `overdue_alert` | `OverdueAlert` | alert | `overdue_aleart` | `mail/recipient_overdue_alter`, `mail/requeters_overdue_alter` | recipients, requester |
| `duedate_alert` | `DuedateAlert` | alert | `overdue_aleart` | `mail/recipient_overdue_alter`, `mail/requeters_overdue_alter` | recipients, requester |
| `flow_extends_date` | `FlowExtendsDate` | run | — | — | không |

> Hằng số trong `FlowConstants` (`flow_start`, `recipient_start`, …) là key chọn **template mail**, không phải `eventType` input.
> Enum `NotifyEvent.EventType` (có `recipient-replaced` dùng dấu gạch ngang) không được dùng ở đâu.

---

## 4. Ma trận field envelope/requester theo event

Ký hiệu: ✅ đọc từ input · 🔁 input bị ghi đè bằng dữ liệu envelope-service · — không dùng

| Field | flow_started | sub_flow_started | recipient_started | recipient_finished | flow_finished | sub_flow_finished | recipient_replaced | recipient_delegated | recipient_forwarded | recipient_replaced_update | daily_alert | overdue_alert | duedate_alert | flow_extends_date |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| envelopeInfo.id | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| envelopeInfo.name | ✅ | ✅ | ✅ | ✅ | ✅ | — | ✅ | ✅ | ✅ | — | ✅ | ✅ | ✅ | — |
| envelopeInfo.status | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | — | ✅ | — | — |
| envelopeInfo.custId | ✅ | — | ✅ | ✅ | ✅ | — | ✅ | ✅ | ✅ | — | ✅ | ✅ | ✅ | — |
| envelopeInfo.envelopeType | — | — | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| envelopeInfo.ticketCreatedDate | ✅ | ✅ | 🔁 (khi isSysUser) | — | — | — | ✅ | ✅ | ✅ | — | — | — | — | — |
| envelopeInfo.roomId / cusProfileId | ✅ | ✅ | 🔁 (khi isSysUser) | — | — | — | 🔁 | 🔁 | 🔁 | — | — | — | — | — |
| requesterInfo.email | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| requesterInfo.name / orgName | ✅ | — | ✅ | ✅ | ✅ | — | ✅ | ✅ | ✅ | — | ✅ | ✅ | ✅ | — |
| recipientsInfo | cả list (lưu) | cả list (lưu) | `[0]` | `[0]` | cả list | — | old + new | old + new | old + new | new | cả list | — | chỉ `id` (lọc) | — |

`recipient_overdue` không đọc field nào.

---

## 5. Chi tiết từng event

### 5.1 `flow_started` → [FlowStart.java](../src/main/java/com/fis/notify/service/eventprocess/service/FlowStart.java)

**Input dùng**
- `envelopeInfo`: `id`, `name`, `status`, `custId` (null → 0), `ticketCreatedDate`, `roomId`, `cusProfileId`.
- `requesterInfo`: `email`, `name`, `orgName`.
- `recipientsInfo`: cả list được lưu vào notification `ENVELOPE`. Không xử lý từng phần tử.
- `transId`.

**Hành vi**
1. Chuyển event sang `notify_event_log`.
2. Tạo notification `ENVELOPE` (owner = requester email, role `requester`).
3. Gọi envelope-service lấy `envNo`, `flowStartDate`, `dueInDays`.
4. Gửi `mail/flowstarted` cho requester nếu config `personalReceiveMail.requester_start` ≠ false.

**Ghi chú**
- Tham số `suffixSubject` truyền vào `createMailSend` là **email requester**. Các event khác truyền `_[envNo]__[envName]_org`. [Inference] Có thể là bug: subject sẽ có đuôi là email khi template subject không có formula.

---

### 5.2 `sub_flow_started` → [SubFlowStart.java](../src/main/java/com/fis/notify/service/eventprocess/service/SubFlowStart.java)

**Input dùng**: giống phần `createNotify` của `flow_started`.
- `envelopeInfo`: `id`, `name`, `status`, `ticketCreatedDate`, `roomId`, `cusProfileId`.
- `requesterInfo.email`, `recipientsInfo` (lưu cả list), `transId`.

**Hành vi**: tạo notification loại `SUB_ENVELOPE`. Không gửi mail.

---

### 5.3 `recipient_started` → [RecipientStart.java](../src/main/java/com/fis/notify/service/eventprocess/service/RecipientStart.java)

**Input dùng**
- `recipientsInfo[0]` (**bắt buộc, chỉ phần tử đầu được xử lý**):
  - Bắt buộc: `id` (phải tồn tại trong envelope, không có → `NoSuchElementException`), `dueDate` (không null-check → NPE).
  - Dùng: `email`, `name`, `role`, `isSysUser`, `inputSign`, `inputSignType`, `password`, `message`, `notifyTypes`, `isSpecial`, `custId`, `orgIn`.
  - `attrs.addedByMail`, `attrs.addedByPhone`, `attrs.addedByName` (thiếu → null).
- `envelopeInfo`:
  - `id`, `name`, `status`.
  - `envelopeType`: `sub_process` → lấy `custId` từ envelope-service; ngược lại dùng `envelopeInfo.custId` (**không default 0**).
  - `ticketCreatedDate`, `roomId`, `cusProfileId`: bị ghi đè từ envelope khi `isSysUser = true`.
- `requesterInfo`: `email`, `name`, `orgName`.

**Hành vi**
1. Khi `specialEvr` bật: tra `specialPersonalService` theo email, gán `isSpecial` + `specialInfo`.
2. `isSysUser = true` → tạo task notification (`TASK`) + SSE `PROCESSING +1`.
3. Cập nhật recipient trong notification của requester.
4. Recipient trong envelope có status `accepted` → **return** (không gửi mail).
5. Ghi activity log (personal + room nếu có `roomId`).
6. Duyệt `notifyTypes` (bỏ qua giá trị bắt đầu bằng `recipient_finish`):
   - Gửi mail **1 lần** nếu (giá trị chứa `email_econtract` **hoặc** recipient có email) và list không chứa `system_suspend_send_mail`. Config nhận mail key = `role`.
   - Gửi thêm cho owner envelope nếu: có template `recipient_start/requester` cho `custId`, cust có service `isNotMyOrg`, owner bật `requester_start`. Gửi 1 mail cho **mỗi** party `isMyOrg = false`.
   - Giá trị không chứa `email_econtract` / `system_suspend_send_mail` → gọi excall với selector = giá trị đó.
7. Gửi Kafka `UPDATE_RECIPIENT_STATUS = processing` sang envelope (sau commit).
8. Push expo `recipient_start`.
9. Auto-sign: `specialEvr` tắt + `isSysUser` + có email + role ∈ {reviewer, signer, stamper} + `checkAutoSign` = true.
10. CECA: theo `role`/`signTypes` của recipient **trong envelope-service** (không lấy từ input).

**`mailTo` trong pramsTemplate**: `coordinator` | `consultant` | `recipient`, ghi đè thành `recipient_special` nếu `isSpecial`.

**Ghi chú**
- `notifyTypes` rỗng → không gửi mail, kể cả khi có email.
- Có email nhưng `notifyTypes` không chứa `email_econtract` → vẫn gửi mail (do điều kiện OR).

---

### 5.4 `recipient_finished` → [RecipientFinish.java](../src/main/java/com/fis/notify/service/eventprocess/service/RecipientFinish.java)

**Input dùng**
- `recipientsInfo[0]` (**bắt buộc**):
  - `id`, `email`, `name`, `role`, `status`, `password`, `message`, `notifyTypes`, `isSysUser`.
  - `dueDate`: được phép null (`dueDateLeft = ""`).
  - `isSpecial` + `specialInfo.componentUrl`: event này **không** tra `specialPersonalService`, nên lấy trực tiếp từ input.
- `envelopeInfo`: `id`, `name`, `custId` (null → 0), `status`, `envelopeType`.
- `requesterInfo`: `email`, `name`, `orgName`.

**Hành vi**
1. Duyệt `notifyTypes`:
   - Bắt đầu bằng `recipient_finish` hoặc chứa `notify_driver_be` / `notify_company_be` → excall (với `notify_*_be`, selector được thêm prefix `recipient_finish_`).
   - Chứa `email_econtract` → gửi `mail/recipientfinish` cho recipient (config key = `role`) và owner (cùng điều kiện như `recipient_started`, config key `requester_finish`).
2. Chuyển event sang log.
3. Push expo `recipient_finish` (attrs có `recipientStatus`).
4. `isSysUser = true` → cập nhật task notification (status = `recipientInfo.status`, content = `message` nếu status ≠ `accepted`) + SSE `PROCESSING -1`.
5. Cập nhật recipient trong notification của requester.

**Ghi chú**
- Khác `recipient_started`: chỉ gửi mail khi `notifyTypes` **có** `email_econtract`.
- [Inference] Gửi `isSpecial = true` mà thiếu `specialInfo` → NPE tại `getSpecialInfo().getComponentUrl()`. Field `specialInfo` có `@Transient`; việc Jackson có bỏ qua nó khi deserialize hay không phụ thuộc cấu hình ObjectMapper (chưa kiểm tra).

---

### 5.5 `flow_finished` → [FlowFinish.java](../src/main/java/com/fis/notify/service/eventprocess/service/FlowFinish.java)

**Input dùng**
- `envelopeInfo`:
  - `status`: `completed` / `rejected` / `voided`; giá trị khác → xử lý như `overdue`. Quyết định prefix subject, key config nhận mail của recipient, gửi CC (chỉ khi `completed`).
  - `id`, `name`, `custId` (null → 0), `envelopeType`.
- `requesterInfo`: `email`, `name`, `orgName`.
- `recipientsInfo` (**không được null**, có thể rỗng). Mỗi phần tử dùng:
  - `id`, `name`, `email`, `dueDate`, `password`, `role`.
  - `status`: `rejected` → lấy `reason`; `processing` + `isSysUser` → SSE trừ đi.
  - `reason`, `isSysUser`.
  - Server **append** thêm recipient của các sub-envelope (từ DB, status ≠ `waiting`).
- `notifyTypes` của từng recipient: lấy từ **envelope-service**, không lấy từ input.

**Hành vi**
1. Chuyển event sang log. Cập nhật status notification `ENVELOPE` + toàn bộ task của envelope (`envelopeStatus`, `refId = null`).
2. Gửi CC (`mail/flowfinished_recipient_cc`) nếu `completed`.
3. Gửi `mail/flowfinished` cho requester (config `requester_finish`).
4. Gửi `mail/flowfinished_recipient` cho từng recipient có email, trừ khi bị `system_suspend_send_mail`. Config key = `envelopeInfo.status`.
5. `completed` → expo `flow_finish_complete`. Ngược lại → SSE `PROCESSING -n` + expo `flow_finish_not_complete`.
6. Kafka (sau commit): `SEND_STATUS_ENVELOPE` và `COPY_ENVELOPE_AFTER_FINISH_FLOW` (kèm toàn bộ `content`).

**Ghi chú**
- `reason` = recipient `rejected` **cuối cùng** trong list có `reason` khác rỗng.
- `recipientsInfo = null` → NPE ở `recipientInfo.addAll(...)`.

---

### 5.6 `sub_flow_finished` → [SubFlowFinish.java](../src/main/java/com/fis/notify/service/eventprocess/service/SubFlowFinish.java)

**Input dùng**
- `envelopeInfo`: `id`, `status`, `envelopeType`. Cần `sub_process` để tìm đúng notification `SUB_ENVELOPE`; giá trị khác sẽ tìm `ENVELOPE`.
- `requesterInfo.email`.
- `recipientsInfo`: không dùng.

**Hành vi**: cập nhật `status`/`envelopeStatus` của notification `SUB_ENVELOPE` và các task thuộc sub-envelope. Không gửi mail.

---

### 5.7 `recipient_replaced` → [RecipientReplaced.java](../src/main/java/com/fis/notify/service/eventprocess/service/RecipientReplaced.java)

**Input dùng**
- `recipientsInfo`:
  - **Bắt buộc** 1 phần tử `isReplaced = true` (người cũ). Không có → `NoSuchElementException`.
  - 1 phần tử `isReplaced = false` (người mới). Không có → dừng sau khi xoá task cũ.
  - Mọi phần tử cần có `isReplaced` khác null: code so sánh `getIsReplaced() == true`, `Boolean` null bị unbox → NPE.
  - Người cũ: `id`, `email` (xoá task cũ), `isSysUser` (SSE/expo).
  - Người mới: `id`, `email`, `name`, `role`, `isSysUser`, `inputSign`, `inputSignType`, `dueDate`, `password`, `message`, `reason`, `isSpecial`.
  - `notifyTypes` của người mới: **bị ghi đè** bằng giá trị từ envelope-service.
- `envelopeInfo`: `id`, `name`, `status`, `custId` (null → 0), `envelopeType`, `ticketCreatedDate`. `roomId`/`cusProfileId` bị ghi đè khi người mới `isSysUser`.
- `requesterInfo`: `email`, `name`, `orgName`.

**Hành vi**
1. Xoá task của người cũ (DB + Elastic).
2. Người mới `isSysUser` → tạo task mới.
3. Cập nhật recipient trong notification của requester.
4. `notifyTypes` chứa `email_econtract` và không bị suspend → `mail/recipientstarted_1`. Config key `recipient_replace`.
5. Giá trị `notifyTypes` khác → excall.
6. SSE/expo `recipient_replace_old` / `recipient_replace_new`. Auto-sign như `recipient_started`.

**Ghi chú**
- `suffixSubject` được nối `_[envNo]_` **3 lần** ([RecipientReplaced.java:195-205](../src/main/java/com/fis/notify/service/eventprocess/service/RecipientReplaced.java:195)) và không có `envName`/`orgName`. [Inference] Bug copy-paste.

---

### 5.8 `recipient_delegated` → [RecipientDelegate.java](../src/main/java/com/fis/notify/service/eventprocess/service/RecipientDelegate.java)

**Input dùng**: cấu trúc giống `recipient_replaced` (old `isReplaced = true`, new `isReplaced = false`). Khác biệt:
- Người cũ `isSysUser` → task cũ chuyển status `delegated` (không xoá).
- Task mới lấy `inputSign` / `inputSignType` của **người cũ**.
- `notifyTypes` của người mới lấy **từ input** (không ghi đè).
- Param thêm: `rcpDelegate = old.email`. `reason = "<old.email>: <new.reason>"`.
- Mail `mail/recipientdelegate`. Template eventType `recipient_delegate`. Config key `recipient_delegate`.

**Ghi chú**: expo `recipient_delegate_old` gửi tới email người cũ, nhưng điều kiện lại kiểm tra email **người mới** khác rỗng.

---

### 5.9 `recipient_forwarded` → [RecipientForward.java](../src/main/java/com/fis/notify/service/eventprocess/service/RecipientForward.java)

**Input dùng**: giống `recipient_delegated`. Khác biệt:
- Task cũ chuyển status `forwarded`.
- Param `rcpForward = old.email`.
- Mail `mail/recipientforward`. Template eventType `recipient_forward`. Config key `recipient_forward`.

---

### 5.10 `recipient_replaced_update` → [RecipientReplacedUpdate.java](../src/main/java/com/fis/notify/service/eventprocess/service/RecipientReplacedUpdate.java)

**Input dùng**
- `recipientsInfo`: phần tử đầu tiên có `isReplaced = false`. Không có → return. `isReplaced` null → NPE.
- `envelopeInfo`: `id`, `status`, `envelopeType`.
- `requesterInfo.email`.

**Hành vi**: chỉ thay recipient trong notification của requester. Không tạo task, không gửi mail.

---

### 5.11 `recipient_overdue` → [RecipientOverdue.java](../src/main/java/com/fis/notify/service/eventprocess/service/RecipientOverdue.java)

**Input dùng**: không có. Toàn bộ thân `process()` đã bị comment.

**Ghi chú**
- Không gọi `updateNotifyEventStatus()`, và job không đổi status khi `process()` chạy xong không lỗi.
- [Inference] Event loại này nằm lại trong `notify_event` với status `w` và bị job lấy lại ở mỗi lượt chạy.

---

### 5.12 `daily_alert` → [DailyAlert.java](../src/main/java/com/fis/notify/service/eventprocess/service/DailyAlert.java)

**Input dùng**
- `recipientsInfo[]` (danh sách cần nhắc). Mỗi phần tử:
  - Điều kiện vào: `reminder` ≠ null, `remindLater` ≠ null, `id` tồn tại trong envelope.
  - `dueDate`: **bắt buộc** khi đủ điều kiện gửi (không null-check → NPE).
  - `email`, `name`, `role`, `password`, `message`, `isSysUser`, `notifyTypes`, `isSpecial`.
- `envelopeInfo`: `id`, `name`, `custId` (null → 0), `envelopeType`.
- `requesterInfo`: `email` (tìm notification `ENVELOPE`, không có → `ERR_E04`), `name`, `orgName`.
- `event.createdDate`: tính kỳ nhắc.

**Điều kiện gửi** (với mỗi recipient):
1. Recipient **và** envelope đều `processing` theo envelope-service (dữ liệu real-time).
2. Recipient có trong notification DB của requester (không có → log `E02`, bỏ qua).
3. `checkTime`:
   - DB `startedDate` null → luôn `true`.
   - Ngược lại → `createdDate - remindLater ngày ≥ startedDate` (so theo ngày).
4. `reminder = true`.

**Gửi**
- `isSpecial` → `mail/recipientstarted_1`, `mailTo = recipient_special`.
- Thường → `mail/dailyalert` nếu có email, không bị `system_suspend_send_mail`, config `daily_alert` ≠ false.
- `notifyTypes` chứa `flow_overdue` hoặc `send_out_daily_remind` → excall.
- `mailTo`: `coordinator` nếu role = coordinator, ngược lại `recipient`.

**Ghi chú**: `process()` không có `@Transactional` (khác các event khác).

---

### 5.13 `overdue_alert` → [OverdueAlert.java](../src/main/java/com/fis/notify/service/eventprocess/service/OverdueAlert.java)

**Input dùng**
- `envelopeInfo`: `id`, `name`, `status` (param `envStatus`), `custId` (null → 0), `envelopeType`.
- `requesterInfo`: `email`, `name`, `orgName`.
- `recipientsInfo`: **không dùng**. Danh sách recipient lấy từ envelope-service (status `processing`, có `contact.email`).

**Hành vi**
1. Set `dueDateStatus = OVERDUEDATE` cho notification `ENVELOPE`. SSE `OVER_DUE +1` nếu trước đó chưa có status và envelope `processing`.
2. Gửi `mail/recipient_overdue_alter` cho recipient, `mail/requeters_overdue_alter` cho requester.
3. Gọi envelope `updateDueDateStatus(OVERDUEDATE)`.

**Ghi chú**
- Không kiểm tra `system_suspend_send_mail` và config nhận mail của recipient.
- Khối `catch (IndexOutOfBoundsException)` không còn bắt được: `findRqtNotification` hiện ném `IllegalStateException("ERR_E04_NOTIFICATION_NOT_FOUND")`. Cùng tình trạng ở `DailyAlert`.

---

### 5.14 `duedate_alert` → [DuedateAlert.java](../src/main/java/com/fis/notify/service/eventprocess/service/DuedateAlert.java)

**Input dùng**
- `envelopeInfo`: `id`, `name`, `custId` (null → 0), `envelopeType`.
- `requesterInfo`: `email`, `name`, `orgName`.
- `recipientsInfo[].id` (**tuỳ chọn**, chỉ dùng để lọc):
  - Có → chỉ xử lý các recipientId này (không có trong envelope → log warn, bỏ qua).
  - Null/rỗng → toàn bộ recipient của envelope.
  - Các field khác của recipient lấy từ envelope-service.

**Hành vi**
1. Set `dueDateStatus = DUEDATE`.
2. Gửi `mail/recipient_overdue_alter` cho recipient `processing` có email và không bị suspend.
3. Envelope có `flowFinish` chứa `flow_processing_cancel_contract_overdue` → excall huỷ hợp đồng.
4. Gửi `mail/requeters_overdue_alter` cho requester. Gọi envelope `updateDueDateStatus(DUEDATE)`.

**Ghi chú**: param `envStatus` hard-code `overdue`, không đọc `envelopeInfo.status`.

---

### 5.15 `flow_extends_date` → [FlowExtendsDate.java](../src/main/java/com/fis/notify/service/eventprocess/service/FlowExtendsDate.java)

**Input dùng**: `envelopeInfo.id`, `envelopeInfo.envelopeType`, `requesterInfo.email`.

**Hành vi**: xoá `dueDateStatus` (set null) của notification `ENVELOPE`, SSE `OVER_DUE -1`. Không gửi mail.

---

## 6. Input theo từng event

**Mức yêu cầu dùng trong các bảng**

| Mức | Ý nghĩa |
|---|---|
| **Bắt buộc** | Thiếu hoặc sai → exception, event chuyển status `f`. |
| **Cần** | Thiếu → không lỗi, nhưng kết quả nghiệp vụ sai hoặc thiếu (không gửi mail, mail thiếu thông tin, không cập nhật được notification). |
| **Tuỳ chọn** | Có thì dùng. Không có thì dùng mặc định hoặc bỏ qua. |
| **Bỏ qua** | Event không đọc. Field vẫn có thể được lưu nguyên vào notification. |

> Format ngày (`dueDate`: `java.util.Date`, `ticketCreatedDate`: `Instant`) phụ thuộc cấu hình ObjectMapper. [Unverified] Chưa kiểm tra format mà envelope/flow service đang gửi.

### 6.0 Input chung cho mọi event

Các field dưới đây được `NotifyEventService.save()` đọc trước khi event vào job. Các bảng 6.1 – 6.15 không nhắc lại.

| Field | Mức | Ghi chú |
|---|---|---|
| `eventType` | Bắt buộc | Tên bean (xem mục 3). |
| `transId` | Tuỳ chọn | Dedup Kafka. Lưu vào `notification.transId` ở các event có tạo notification. |
| `content.envelopeInfo` | Bắt buộc | null → NPE khi lưu event. |
| `content.envelopeInfo.id` | Bắt buộc | Round-robin `instId`/`workerId`. Chứa `_subprocess_` → cắt lấy phần trước. |
| `content.envelopeInfo.priorityMode` | Tuỳ chọn | Mặc định `high`. |
| `content.requesterInfo.email` | Bắt buộc | Ghi vào `notify_event.created_by`. `requesterInfo` null → NPE. |

### 6.0.1 Tổng quan khối list `recipientsInfo` theo event

| Event | `recipientsInfo` | Số phần tử | Phần tử được xử lý |
|---|---|---|---|
| `flow_started` | Tuỳ chọn | 0..n | Không xử lý. Lưu nguyên vào notification `ENVELOPE`, các event sau đọc lại. |
| `sub_flow_started` | Tuỳ chọn | 0..n | Không xử lý. Lưu nguyên vào notification `SUB_ENVELOPE`, `flow_finished` đọc lại. |
| `recipient_started` | Bắt buộc | ≥ 1 (nên đúng 1) | Chỉ `[0]`. |
| `recipient_finished` | Bắt buộc | ≥ 1 (nên đúng 1) | Chỉ `[0]`. |
| `flow_finished` | Bắt buộc (khác null) | 0..n | Tất cả. |
| `sub_flow_finished` | Bỏ qua | — | — |
| `recipient_replaced` | Bắt buộc | 2 | Phần tử đầu tiên `isReplaced = true` (cũ) và đầu tiên `isReplaced = false` (mới). |
| `recipient_delegated` | Bắt buộc | 2 | Như `recipient_replaced`. |
| `recipient_forwarded` | Bắt buộc | 2 | Như `recipient_replaced`. |
| `recipient_replaced_update` | Cần | 1..2 | Phần tử đầu tiên `isReplaced = false`. |
| `recipient_overdue` | Bỏ qua | — | — |
| `daily_alert` | Cần | 0..n | Tất cả, lọc theo điều kiện nhắc. |
| `overdue_alert` | Bỏ qua | — | Recipient lấy từ envelope-service. |
| `duedate_alert` | Tuỳ chọn | 0..n | Chỉ đọc `id` để lọc. Rỗng → mọi recipient trong envelope. |
| `flow_extends_date` | Bỏ qua | — | — |

---

### 6.1 `flow_started`

**Khối `envelopeInfo` / `requesterInfo`**

| Field | Mức | Ghi chú |
|---|---|---|
| `envelopeInfo.id` | Bắt buộc | Dạng `sid_<envelopeId>`. Lưu làm `resourceId` của notification. |
| `envelopeInfo.name` | Cần | Tên notification, param `envName`. |
| `envelopeInfo.status` | Cần | Status của notification `ENVELOPE`. |
| `envelopeInfo.custId` | Tuỳ chọn | null → `0`. |
| `envelopeInfo.ticketCreatedDate` | Tuỳ chọn | Server copy vào từng phần tử `recipientsInfo`. |
| `envelopeInfo.roomId`, `cusProfileId` | Tuỳ chọn | Index lên Elastic. |
| `requesterInfo.email` | Bắt buộc | Owner notification `ENVELOPE`, người nhận mail. |
| `requesterInfo.name` | Cần | Param `rqtName`. |
| `requesterInfo.orgName` | Cần | Param `orgName`. |

Bỏ qua: `envelopeInfo.envelopeType`, `envelopeInfo.note`.

**Khối list `recipientsInfo`** (lưu nguyên vào `notification.recipients`)

| Field mỗi phần tử | Mức | Ghi chú |
|---|---|---|
| `id` | Cần | Các event `recipient_*` sau tìm recipient trong list này theo `id`. Phần tử có `id` null → NPE ở `updateRequesterNotification` của event sau. |
| `status` | Cần | `daily_alert` đọc lại (log cảnh báo khi `waiting`). |
| `email`, `name`, `role`, … | Tuỳ chọn | Lưu để hiển thị. |

**Payload mẫu**

```json
{
  "eventType": "flow_started",
  "transId": "tx-0001",
  "content": {
    "envelopeInfo": {
      "id": "sid_123456", "name": "Hợp đồng dịch vụ", "status": "processing", "custId": 10,
      "ticketCreatedDate": "2026-12-18T02:00:00Z", "roomId": "room_1", "cusProfileId": "cp_1"
    },
    "requesterInfo": { "name": "Nguyễn Văn A", "email": "requester@example.com", "orgName": "FIS" },
    "recipientsInfo": [
      { "id": "rcp_1", "name": "Trần Thị B", "email": "signer@example.com", "role": "signer", "status": "waiting", "isSysUser": true },
      { "id": "rcp_2", "name": "Lê Văn C", "email": "reviewer@example.com", "role": "reviewer", "status": "waiting", "isSysUser": false }
    ]
  }
}
```

---

### 6.2 `sub_flow_started`

**Khối `envelopeInfo` / `requesterInfo`**

| Field | Mức | Ghi chú |
|---|---|---|
| `envelopeInfo.id` | Bắt buộc | Có thể chứa `_subprocess_`; server cắt về id envelope chính. Lưu làm `resourceId`. |
| `envelopeInfo.name` | Cần | Tên notification. |
| `envelopeInfo.status` | Cần | Status của notification `SUB_ENVELOPE`. |
| `envelopeInfo.ticketCreatedDate` | Tuỳ chọn | Copy vào từng recipient. |
| `envelopeInfo.roomId`, `cusProfileId` | Tuỳ chọn | Index lên Elastic. |
| `requesterInfo.email` | Bắt buộc | Owner notification `SUB_ENVELOPE`. |

Bỏ qua: `envelopeInfo.custId`, `envelopeInfo.envelopeType`, `requesterInfo.name`, `requesterInfo.orgName`.

**Khối list `recipientsInfo`** (lưu nguyên vào `notification.recipients` của `SUB_ENVELOPE`)

| Field mỗi phần tử | Mức | Ghi chú |
|---|---|---|
| `id` | Cần | Các event `recipient_*` của sub-envelope (`envelopeType = sub_process`) khớp recipient theo `id`. Phần tử có `id` null → NPE ở event sau. |
| `status` | Cần | `flow_finished` của envelope chính lấy các phần tử có status ≠ `waiting` để gửi mail kết thúc. |
| `email`, `name`, `role`, `dueDate`, `password`, `reason`, `isSysUser` | Cần | `flow_finished` của envelope chính dùng các field này để gửi mail cho recipient sub-flow. |

**Payload mẫu**

```json
{
  "eventType": "sub_flow_started",
  "content": {
    "envelopeInfo": { "id": "sid_123456_subprocess_1", "name": "Phụ lục 01", "status": "processing", "envelopeType": "sub_process" },
    "requesterInfo": { "name": "Nguyễn Văn A", "email": "requester@example.com", "orgName": "FIS" },
    "recipientsInfo": [
      { "id": "rcp_s1", "name": "Phạm D", "email": "sub-signer@example.com", "role": "signer", "status": "waiting", "isSysUser": true }
    ]
  }
}
```

> [Unverified] Phần sau `_subprocess_` trong `id` mẫu là giả định. Code notify chỉ cắt lấy phần trước `_subprocess_`.

---

### 6.3 `recipient_started`

**Khối `envelopeInfo` / `requesterInfo`**

| Field | Mức | Ghi chú |
|---|---|---|
| `envelopeInfo.id` | Bắt buộc | Dạng `sid_<envelopeId>`; `substring(4)` để gọi envelope-service. |
| `envelopeInfo.name` | Cần | Tên task, param `envName`, expo. |
| `envelopeInfo.status` | Cần | Status task mới và `envelopeStatus` của notification requester. |
| `envelopeInfo.envelopeType` | Cần | `sub_process` → lấy `custId` từ envelope-service. Quyết định loại notification requester cần tìm. |
| `envelopeInfo.custId` | Cần | Dùng khi `envelopeType ≠ sub_process`. **Không** default `0`. |
| `requesterInfo.email` | Bắt buộc | Tìm notification `ENVELOPE` (không có → `ERR_E04`). |
| `requesterInfo.name` | Cần | Param `rqtName`. |
| `requesterInfo.orgName` | Cần | Param `orgName`, subject. |

Bỏ qua (bị ghi đè từ envelope-service): `envelopeInfo.ticketCreatedDate`, `roomId`, `cusProfileId`.

**Khối list `recipientsInfo`** — chỉ đọc `[0]`

| Field `[0]` | Mức | Ghi chú |
|---|---|---|
| `id` | Bắt buộc | Phải có trong envelope, không có → `NoSuchElementException`. |
| `dueDate` | Bắt buộc | Tính `dueDateLeft`, không null-check → NPE. |
| `email` | Cần | Owner task, người nhận mail, auto-sign, expo. |
| `name` | Cần | Param `rcpName`. |
| `role` | Cần | Role của task, prefix subject, `mailTo`, key config nhận mail, auto-sign. |
| `isSysUser` | Cần | `true` → tạo task, SSE, link `/manage/task?id=`. Mặc định `false`. |
| `notifyTypes` | Cần | Rỗng → không gửi mail, không gọi excall. Xem bảng giá trị bên dưới. |
| `status` | Tuỳ chọn | Lưu vào notification requester, forward sang excall. |
| `password` | Tuỳ chọn | Param mail. Bị xoá khỏi param khi `isSysUser` hoặc là owner. |
| `message` | Tuỳ chọn | Param mail. |
| `inputSign`, `inputSignType` | Tuỳ chọn | Ghi vào task. |
| `isSpecial` | Tuỳ chọn | Mặc định `false`. Khi bật `specialEvr`, server tự tính lại. |
| `specialInfo.componentUrl` | Cần khi `isSpecial = true` và `specialEvr` tắt | Thiếu → NPE. |
| `custId`, `orgIn` | Tuỳ chọn | Ghi activity log của recipient. |
| `phone` | Tuỳ chọn | Forward sang excall. |

Bỏ qua: `startedDate`, `timeAction` (server gán), `reason`, `reminder`, `remindLater`, `isReplaced`.

**Khối map `attrs`** (trong `[0]`)

| Key | Mức | Ghi chú |
|---|---|---|
| `addedByMail` | Tuỳ chọn | Param mail. Thiếu → null. |
| `addedByPhone` | Tuỳ chọn | Param mail. Thiếu → null. |
| `addedByName` | Tuỳ chọn | Param mail. Thiếu → null. |

**Giá trị trong list `notifyTypes`**

| Giá trị | Tác dụng |
|---|---|
| bắt đầu bằng `recipient_finish` | Bị bỏ qua hoàn toàn. |
| `email_econtract` | Cho phép gửi mail. Không bắt buộc: recipient có email cũng đủ điều kiện. |
| `system_suspend_send_mail` | Chặn gửi mail. |
| giá trị khác | Gọi excall với selector = giá trị đó. |

**Payload mẫu**

```json
{
  "eventType": "recipient_started",
  "transId": "tx-0002",
  "content": {
    "envelopeInfo": { "id": "sid_123456", "name": "Hợp đồng dịch vụ", "status": "processing", "custId": 10, "envelopeType": "main_process" },
    "requesterInfo": { "name": "Nguyễn Văn A", "email": "requester@example.com", "orgName": "FIS" },
    "recipientsInfo": [
      {
        "id": "rcp_1", "name": "Trần Thị B", "email": "signer@example.com", "phone": "0900000000",
        "role": "signer", "status": "processing", "isSysUser": true,
        "dueDate": "2026-12-25T00:00:00.000+07:00",
        "notifyTypes": "[\"email_econtract\"]",
        "message": "Vui lòng ký", "password": null,
        "inputSign": false, "inputSignType": null,
        "custId": 10, "orgIn": "FIS",
        "attrs": { "addedByName": "Nguyễn Văn A", "addedByMail": "requester@example.com", "addedByPhone": null }
      }
    ]
  }
}
```

---

### 6.4 `recipient_finished`

**Khối `envelopeInfo` / `requesterInfo`**

| Field | Mức | Ghi chú |
|---|---|---|
| `envelopeInfo.id` | Bắt buộc | Dạng `sid_<envelopeId>`. |
| `envelopeInfo.name` | Cần | Param `envName`, expo. |
| `envelopeInfo.status` | Cần | `envelopeStatus` của notification requester. |
| `envelopeInfo.envelopeType` | Cần | Loại notification requester cần tìm. |
| `envelopeInfo.custId` | Tuỳ chọn | null → `0`. |
| `requesterInfo.email` | Bắt buộc | Tìm notification `ENVELOPE` (không có → `ERR_E04`). |
| `requesterInfo.name`, `orgName` | Cần | Param mail, subject. |

Bỏ qua: `envelopeInfo.ticketCreatedDate`, `roomId`, `cusProfileId`.

**Khối list `recipientsInfo`** — chỉ đọc `[0]`

| Field `[0]` | Mức | Ghi chú |
|---|---|---|
| `id` | Bắt buộc | Tìm task của recipient khi `isSysUser = true` (null + có task → NPE). Khớp phần tử trong notification requester. |
| `email` | Cần | Người nhận mail, owner task, expo. |
| `status` | Cần | Status mới của task (`accepted` / `rejected` / …), attr `recipientStatus` của expo. |
| `isSysUser` | Cần | `true` → cập nhật task + SSE `PROCESSING -1`. |
| `notifyTypes` | Cần | Chỉ gửi mail khi có `email_econtract`. Xem bảng giá trị bên dưới. |
| `name`, `role` | Cần | Param mail. `role` là key config nhận mail. |
| `message` | Tuỳ chọn | Param mail. Thành nội dung task khi `status ≠ accepted`. |
| `dueDate` | Tuỳ chọn | null → `dueDateLeft = ""`. |
| `password` | Tuỳ chọn | Param mail. |
| `isSpecial` | Tuỳ chọn | Event này **không** tra `specialPersonalService`; lấy thẳng từ input. |
| `specialInfo.componentUrl` | Cần khi `isSpecial = true` | Thiếu → NPE. |

**Giá trị trong list `notifyTypes`**

| Giá trị | Tác dụng |
|---|---|
| `email_econtract` | Gửi `mail/recipientfinish` cho recipient và owner. |
| bắt đầu bằng `recipient_finish` | Gọi excall với selector = giá trị đó. |
| chứa `notify_driver_be` / `notify_company_be` | Gọi excall với selector = `recipient_finish_<giá trị>`. |
| `system_suspend_send_mail` | **Không** được kiểm tra ở event này. |

**Payload mẫu**

```json
{
  "eventType": "recipient_finished",
  "content": {
    "envelopeInfo": { "id": "sid_123456", "name": "Hợp đồng dịch vụ", "status": "processing", "custId": 10, "envelopeType": "main_process" },
    "requesterInfo": { "name": "Nguyễn Văn A", "email": "requester@example.com", "orgName": "FIS" },
    "recipientsInfo": [
      {
        "id": "rcp_1", "name": "Trần Thị B", "email": "signer@example.com",
        "role": "signer", "status": "accepted", "isSysUser": true,
        "dueDate": "2026-12-25T00:00:00.000+07:00",
        "notifyTypes": "[\"email_econtract\",\"recipient_finish_callback\"]",
        "message": null
      }
    ]
  }
}
```

---

### 6.5 `flow_finished`

**Khối `envelopeInfo` / `requesterInfo`**

| Field | Mức | Ghi chú |
|---|---|---|
| `envelopeInfo.id` | Bắt buộc | Dạng `sid_<envelopeId>`. |
| `envelopeInfo.status` | Cần | `completed` / `rejected` / `voided`; giá trị khác → xử lý như `overdue`. Quyết định subject, key config nhận mail, gửi CC. |
| `envelopeInfo.name` | Cần | Param mail, expo. |
| `envelopeInfo.envelopeType` | Cần | Loại notification requester cần tìm. |
| `envelopeInfo.custId` | Tuỳ chọn | null → `0`. |
| `requesterInfo.email` | Bắt buộc | Tìm notification `ENVELOPE`, người nhận mail requester. |
| `requesterInfo.name`, `orgName` | Cần | Param mail, subject. |

Bỏ qua: `envelopeInfo.ticketCreatedDate`, `roomId`, `cusProfileId`.
Toàn bộ `content` được chuyển tiếp qua Kafka `COPY_ENVELOPE_AFTER_FINISH_FLOW`.

**Khối list `recipientsInfo`** — đọc tất cả phần tử. List không được null. Server append thêm recipient của sub-envelope (từ DB, status ≠ `waiting`).

| Field mỗi phần tử | Mức | Ghi chú |
|---|---|---|
| `email` | Cần | Người nhận mail kết thúc. Rỗng → không gửi. |
| `id` | Cần | Tra `notifyTypes` trong envelope-service để kiểm tra `system_suspend_send_mail`. |
| `status` | Cần | `rejected` → lấy `reason`. `processing` + `isSysUser` → SSE `PROCESSING -1`. |
| `isSysUser` | Cần | Dùng cho SSE. |
| `reason` | Tuỳ chọn | Đọc khi `status = rejected`. Lấy phần tử rejected **cuối cùng**. |
| `name`, `role`, `dueDate`, `password` | Tuỳ chọn | Param mail. |

Bỏ qua: `notifyTypes` (lấy từ envelope-service).

**Payload mẫu**

```json
{
  "eventType": "flow_finished",
  "content": {
    "envelopeInfo": { "id": "sid_123456", "name": "Hợp đồng dịch vụ", "status": "rejected", "custId": 10, "envelopeType": "main_process" },
    "requesterInfo": { "name": "Nguyễn Văn A", "email": "requester@example.com", "orgName": "FIS" },
    "recipientsInfo": [
      { "id": "rcp_1", "name": "Trần Thị B", "email": "signer@example.com", "role": "signer", "status": "rejected", "reason": "Sai thông tin", "isSysUser": true },
      { "id": "rcp_2", "name": "Lê Văn C", "email": "reviewer@example.com", "role": "reviewer", "status": "processing", "isSysUser": true }
    ]
  }
}
```

---

### 6.6 `sub_flow_finished`

**Khối `envelopeInfo` / `requesterInfo`**

| Field | Mức | Ghi chú |
|---|---|---|
| `envelopeInfo.id` | Bắt buộc | Có thể chứa `_subprocess_`; server cắt về id envelope chính. |
| `envelopeInfo.envelopeType` | Cần | Phải là `sub_process` để tìm notification `SUB_ENVELOPE`. Giá trị khác → tìm `ENVELOPE`. |
| `envelopeInfo.status` | Cần | Status mới của notification `SUB_ENVELOPE` và các task sub-envelope. |
| `requesterInfo.email` | Bắt buộc | Owner notification `SUB_ENVELOPE` (không có → `ERR_E04`). |

Bỏ qua: các field còn lại của `envelopeInfo` và `requesterInfo`.

**Khối list `recipientsInfo`**: bỏ qua.

**Payload mẫu**

```json
{
  "eventType": "sub_flow_finished",
  "content": {
    "envelopeInfo": { "id": "sid_123456_subprocess_1", "status": "completed", "envelopeType": "sub_process" },
    "requesterInfo": { "email": "requester@example.com" },
    "recipientsInfo": []
  }
}
```

---

### 6.7 `recipient_replaced`

**Khối `envelopeInfo` / `requesterInfo`**

| Field | Mức | Ghi chú |
|---|---|---|
| `envelopeInfo.id` | Bắt buộc | Dạng `sid_<envelopeId>`. |
| `envelopeInfo.name` | Cần | Tên task mới, param mail. |
| `envelopeInfo.status` | Cần | Status task mới, `envelopeStatus` của notification requester. |
| `envelopeInfo.envelopeType` | Cần | Loại notification requester cần tìm. |
| `envelopeInfo.custId` | Tuỳ chọn | null → `0`. |
| `envelopeInfo.ticketCreatedDate` | Tuỳ chọn | Copy vào task mới. |
| `requesterInfo.email` | Bắt buộc | Tìm notification `ENVELOPE` (không có → `ERR_E04`). |
| `requesterInfo.name`, `orgName` | Cần | Param mail, subject. |

Bỏ qua (bị ghi đè từ envelope-service): `envelopeInfo.roomId`, `cusProfileId`.

**Khối list `recipientsInfo`** — 2 phần tử. **Mọi phần tử** phải có `isReplaced` khác null (`Boolean` null bị unbox → NPE).

*Phần tử cũ* (`isReplaced = true`, bắt buộc có, không có → `NoSuchElementException`):

| Field | Mức | Ghi chú |
|---|---|---|
| `isReplaced` | Bắt buộc | `true`. |
| `id` | Bắt buộc | Tìm task cũ để xoá. null + có task → NPE. |
| `email` | Cần | Owner task cũ. **Bắt buộc** khi `isSysUser = true` (so sánh `old.email.equals(...)` → NPE). |
| `isSysUser` | Cần | Quyết định SSE / expo cho người cũ. |

*Phần tử mới* (`isReplaced = false`, không có → dừng sau khi xoá task cũ):

| Field | Mức | Ghi chú |
|---|---|---|
| `isReplaced` | Bắt buộc | `false`. |
| `id` | Cần | Tra `notifyTypes` trong envelope, cập nhật notification requester. |
| `email` | Cần | Owner task mới, người nhận mail, auto-sign. |
| `name`, `role` | Cần | Task, prefix subject, param mail, auto-sign. |
| `isSysUser` | Cần | `true` → tạo task mới. |
| `inputSign`, `inputSignType` | Tuỳ chọn | Ghi vào task mới. |
| `dueDate`, `password`, `message` | Tuỳ chọn | Param mail. |
| `reason` | Tuỳ chọn | Param `reason = "<new.email>: <reason>"`. |
| `isSpecial` (+ `specialInfo.componentUrl`) | Tuỳ chọn | Như `recipient_started`. |

Bỏ qua: `notifyTypes` của phần tử mới (bị ghi đè bằng giá trị trong envelope-service).

**Giá trị trong list `notifyTypes`** (lấy từ envelope-service)

| Giá trị | Tác dụng |
|---|---|
| `email_econtract` | Gửi `mail/recipientstarted_1` (khi có email). |
| `system_suspend_send_mail` | Chặn gửi mail. |
| giá trị khác | Gọi excall với selector = giá trị đó. |

**Payload mẫu**

```json
{
  "eventType": "recipient_replaced",
  "content": {
    "envelopeInfo": { "id": "sid_123456", "name": "Hợp đồng dịch vụ", "status": "processing", "custId": 10, "envelopeType": "main_process" },
    "requesterInfo": { "name": "Nguyễn Văn A", "email": "requester@example.com", "orgName": "FIS" },
    "recipientsInfo": [
      { "id": "rcp_1", "email": "old@example.com", "isSysUser": true, "isReplaced": true },
      {
        "id": "rcp_1", "name": "Hoàng E", "email": "new@example.com", "role": "signer",
        "isSysUser": true, "isReplaced": false,
        "dueDate": "2026-12-25T00:00:00.000+07:00", "reason": "Thay người ký",
        "inputSign": false
      }
    ]
  }
}
```

> [Unverified] `id` của người cũ và người mới giống hay khác nhau do envelope/flow service quyết định. Code notify không ràng buộc.

---

### 6.8 `recipient_delegated`

**Khối `envelopeInfo` / `requesterInfo`**: giống 6.7.

**Khối list `recipientsInfo`** — 2 phần tử, mọi phần tử cần `isReplaced` khác null.

*Phần tử cũ* (`isReplaced = true`, bắt buộc có):

| Field | Mức | Ghi chú |
|---|---|---|
| `isReplaced` | Bắt buộc | `true`. |
| `id` | Cần | Tìm task cũ để chuyển status `delegated`. **Bắt buộc** khi `isSysUser = true` (null + có task → NPE). |
| `email` | Cần | Owner task cũ, param `rcpDelegate`, prefix `reason`. **Bắt buộc** khi `isSysUser = true`. |
| `isSysUser` | Cần | `true` → cập nhật task cũ sang `delegated`, SSE. |
| `inputSign`, `inputSignType` | Cần | Được dùng cho **task mới**. |
| `message` | Tuỳ chọn | Thành nội dung task cũ. |

*Phần tử mới* (`isReplaced = false`):

| Field | Mức | Ghi chú |
|---|---|---|
| `isReplaced` | Bắt buộc | `false`. |
| `id` | Cần | Cập nhật notification requester. |
| `email` | Cần | Owner task mới, người nhận mail, auto-sign. |
| `name`, `role` | Cần | Task, param mail, auto-sign. |
| `isSysUser` | Cần | `true` → tạo task mới. |
| `notifyTypes` | Cần | Lấy **từ input** (khác 6.7). |
| `dueDate`, `password`, `message` | Tuỳ chọn | Param mail. |
| `reason` | Tuỳ chọn | Param `reason = "<old.email>: <reason>"`. |
| `isSpecial` (+ `specialInfo.componentUrl`) | Tuỳ chọn | Như `recipient_started`. |

Bỏ qua: `inputSign`, `inputSignType` của phần tử mới.

**Giá trị trong list `notifyTypes`**: như 6.7 (`email_econtract` → `mail/recipientdelegate`).

**Payload mẫu**

```json
{
  "eventType": "recipient_delegated",
  "content": {
    "envelopeInfo": { "id": "sid_123456", "name": "Hợp đồng dịch vụ", "status": "processing", "custId": 10, "envelopeType": "main_process" },
    "requesterInfo": { "name": "Nguyễn Văn A", "email": "requester@example.com", "orgName": "FIS" },
    "recipientsInfo": [
      { "id": "rcp_1", "email": "old@example.com", "isSysUser": true, "isReplaced": true, "inputSign": true, "inputSignType": "otp" },
      {
        "id": "rcp_1", "name": "Hoàng E", "email": "new@example.com", "role": "signer",
        "isSysUser": true, "isReplaced": false,
        "notifyTypes": "[\"email_econtract\"]",
        "dueDate": "2026-12-25T00:00:00.000+07:00", "reason": "Đi công tác"
      }
    ]
  }
}
```

---

### 6.9 `recipient_forwarded`

**Khối `envelopeInfo` / `requesterInfo`**: giống 6.7.

**Khối list `recipientsInfo`**: giống 6.8. Khác biệt:
- Task cũ chuyển status `forwarded`.
- `old.email` vào param `rcpForward`.
- `email_econtract` → `mail/recipientforward`.

**Payload mẫu**

```json
{
  "eventType": "recipient_forwarded",
  "content": {
    "envelopeInfo": { "id": "sid_123456", "name": "Hợp đồng dịch vụ", "status": "processing", "custId": 10, "envelopeType": "main_process" },
    "requesterInfo": { "name": "Nguyễn Văn A", "email": "requester@example.com", "orgName": "FIS" },
    "recipientsInfo": [
      { "id": "rcp_1", "email": "old@example.com", "isSysUser": true, "isReplaced": true, "inputSign": false },
      {
        "id": "rcp_1", "name": "Hoàng E", "email": "new@example.com", "role": "reviewer",
        "isSysUser": false, "isReplaced": false,
        "notifyTypes": "[\"email_econtract\"]", "reason": "Chuyển cho phòng pháp chế"
      }
    ]
  }
}
```

---

### 6.10 `recipient_replaced_update`

**Khối `envelopeInfo` / `requesterInfo`**

| Field | Mức | Ghi chú |
|---|---|---|
| `envelopeInfo.id` | Bắt buộc | Cùng format với `resourceId` đã lưu ở `flow_started` (event này không `substring(4)`). |
| `envelopeInfo.status` | Cần | `envelopeStatus` của notification requester. |
| `envelopeInfo.envelopeType` | Cần | Loại notification requester cần tìm. |
| `requesterInfo.email` | Bắt buộc | Tìm notification `ENVELOPE` (không có → `ERR_E04`). |

Bỏ qua: các field còn lại.

**Khối list `recipientsInfo`** — đọc phần tử đầu tiên `isReplaced = false`. Không có → return. Mọi phần tử duyệt qua cần `isReplaced` khác null.

| Field | Mức | Ghi chú |
|---|---|---|
| `isReplaced` | Bắt buộc | `false`. |
| `id` | Cần | Khớp phần tử trong notification requester. Không khớp → không cập nhật gì. |
| Các field còn lại | Tuỳ chọn | Cả object thay vào phần tử cũ trong notification requester. |

**Payload mẫu**

```json
{
  "eventType": "recipient_replaced_update",
  "content": {
    "envelopeInfo": { "id": "sid_123456", "status": "processing", "envelopeType": "main_process" },
    "requesterInfo": { "email": "requester@example.com" },
    "recipientsInfo": [
      { "id": "rcp_1", "name": "Hoàng E", "email": "new@example.com", "role": "signer", "status": "processing", "isSysUser": true, "isReplaced": false }
    ]
  }
}
```

---

### 6.11 `recipient_overdue`

Chỉ dùng input chung (6.0). `process()` không đọc field nào.

**Payload mẫu**

```json
{
  "eventType": "recipient_overdue",
  "content": {
    "envelopeInfo": { "id": "sid_123456" },
    "requesterInfo": { "email": "requester@example.com" }
  }
}
```

---

### 6.12 `daily_alert`

**Khối `envelopeInfo` / `requesterInfo`**

| Field | Mức | Ghi chú |
|---|---|---|
| `envelopeInfo.id` | Bắt buộc | Dạng `sid_<envelopeId>`. |
| `envelopeInfo.envelopeType` | Cần | Loại notification requester cần tìm. |
| `envelopeInfo.name` | Cần | Param `envName`, subject. |
| `envelopeInfo.custId` | Tuỳ chọn | null → `0`. |
| `requesterInfo.email` | Bắt buộc | Tìm notification `ENVELOPE` (không có → `ERR_E04`). |
| `requesterInfo.name`, `orgName` | Cần | Param mail. |

Bỏ qua: `envelopeInfo.status` (dùng status sống từ envelope-service), `ticketCreatedDate`, `roomId`, `cusProfileId`.

**Khối list `recipientsInfo`** — danh sách cần nhắc, đọc tất cả phần tử.

| Field mỗi phần tử | Mức | Ghi chú |
|---|---|---|
| `id` | Cần | Phải có trong envelope-service và trong notification requester. Không có → bỏ qua phần tử. |
| `reminder` | Cần | null → bỏ qua. `false` → không gửi. |
| `remindLater` | Cần | Số ngày giãn cách nhắc. null → bỏ qua. |
| `dueDate` | Bắt buộc khi đủ điều kiện gửi | Không null-check → NPE. |
| `email` | Cần | Người nhận mail. |
| `name`, `role` | Cần | Param mail. `role = coordinator` → `mailTo = coordinator`. |
| `isSysUser` | Cần | `true` + có task processing → thêm link task. |
| `notifyTypes` | Cần | Xem bảng giá trị bên dưới. |
| `password`, `message` | Tuỳ chọn | Param mail. |
| `isSpecial` (+ `specialInfo.componentUrl`) | Tuỳ chọn | `true` → template special. |

Bỏ qua: `status`, `startedDate` (đọc từ envelope-service và notification DB).

**Giá trị trong list `notifyTypes`**

| Giá trị | Tác dụng |
|---|---|
| `system_suspend_send_mail` | Chặn gửi mail (nhánh thường). |
| chứa `flow_overdue` hoặc `send_out_daily_remind` | Gọi excall với selector = giá trị đó. |
| `email_econtract` | Không bắt buộc ở event này. |

**Payload mẫu**

```json
{
  "eventType": "daily_alert",
  "content": {
    "envelopeInfo": { "id": "sid_123456", "name": "Hợp đồng dịch vụ", "custId": 10, "envelopeType": "main_process" },
    "requesterInfo": { "name": "Nguyễn Văn A", "email": "requester@example.com", "orgName": "FIS" },
    "recipientsInfo": [
      {
        "id": "rcp_1", "name": "Trần Thị B", "email": "signer@example.com", "role": "signer",
        "isSysUser": true, "reminder": true, "remindLater": 2,
        "dueDate": "2026-12-25T00:00:00.000+07:00",
        "notifyTypes": "[\"email_econtract\"]"
      }
    ]
  }
}
```

---

### 6.13 `overdue_alert`

**Khối `envelopeInfo` / `requesterInfo`**

| Field | Mức | Ghi chú |
|---|---|---|
| `envelopeInfo.id` | Bắt buộc | Dạng `sid_<envelopeId>`. |
| `envelopeInfo.envelopeType` | Cần | Loại notification requester cần tìm. |
| `envelopeInfo.name` | Cần | Param `envName`, subject. |
| `envelopeInfo.status` | Cần | Param `envStatus`. |
| `envelopeInfo.custId` | Tuỳ chọn | null → `0`. |
| `requesterInfo.email` | Bắt buộc | Tìm notification `ENVELOPE` (không có → `ERR_E04`), người nhận mail requester. |
| `requesterInfo.name`, `orgName` | Cần | Param mail, subject. |

**Khối list `recipientsInfo`**: bỏ qua. Danh sách người nhận lấy từ envelope-service (recipient `processing` có email).

**Payload mẫu**

```json
{
  "eventType": "overdue_alert",
  "content": {
    "envelopeInfo": { "id": "sid_123456", "name": "Hợp đồng dịch vụ", "status": "processing", "custId": 10, "envelopeType": "main_process" },
    "requesterInfo": { "name": "Nguyễn Văn A", "email": "requester@example.com", "orgName": "FIS" },
    "recipientsInfo": []
  }
}
```

---

### 6.14 `duedate_alert`

**Khối `envelopeInfo` / `requesterInfo`**

| Field | Mức | Ghi chú |
|---|---|---|
| `envelopeInfo.id` | Bắt buộc | Dạng `sid_<envelopeId>`. |
| `envelopeInfo.envelopeType` | Cần | Loại notification requester cần tìm. |
| `envelopeInfo.name` | Cần | Param `envName`, subject. |
| `envelopeInfo.custId` | Tuỳ chọn | null → `0`. |
| `requesterInfo.email` | Bắt buộc | Tìm notification `ENVELOPE`, người nhận mail requester. |
| `requesterInfo.name`, `orgName` | Cần | Param mail, subject. |

Bỏ qua: `envelopeInfo.status` (param `envStatus` hard-code `overdue`).

**Khối list `recipientsInfo`** — chỉ dùng để lọc

| Field mỗi phần tử | Mức | Ghi chú |
|---|---|---|
| `id` | Tuỳ chọn | Có → chỉ gửi cho các recipient này. Không có trong envelope → bỏ qua. List rỗng/null → gửi cho mọi recipient `processing`. |

Bỏ qua: mọi field khác (lấy từ envelope-service).

**Payload mẫu**

```json
{
  "eventType": "duedate_alert",
  "content": {
    "envelopeInfo": { "id": "sid_123456", "name": "Hợp đồng dịch vụ", "custId": 10, "envelopeType": "main_process" },
    "requesterInfo": { "name": "Nguyễn Văn A", "email": "requester@example.com", "orgName": "FIS" },
    "recipientsInfo": [ { "id": "rcp_1" } ]
  }
}
```

---

### 6.15 `flow_extends_date`

**Khối `envelopeInfo` / `requesterInfo`**

| Field | Mức | Ghi chú |
|---|---|---|
| `envelopeInfo.id` | Bắt buộc | Cùng format với `resourceId` đã lưu ở `flow_started`. |
| `envelopeInfo.envelopeType` | Cần | Loại notification requester cần tìm. |
| `requesterInfo.email` | Bắt buộc | Tìm notification `ENVELOPE` (không có → `ERR_E04`), nhận SSE `OVER_DUE -1`. |

Bỏ qua: các field còn lại.

**Khối list `recipientsInfo`**: bỏ qua.

**Payload mẫu**

```json
{
  "eventType": "flow_extends_date",
  "content": {
    "envelopeInfo": { "id": "sid_123456", "envelopeType": "main_process" },
    "requesterInfo": { "email": "requester@example.com" }
  }
}
```
