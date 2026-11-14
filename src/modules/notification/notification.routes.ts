import { Router } from 'express';
import controller from './notification.controller';
import { authenticate, requireTenant } from '@/middleware/jwtAuth';

const router = Router();

router.use(authenticate, requireTenant);

router.post('/', (req, res) => controller.create(req, res));
router.get('/', (req, res) => controller.list(req, res));
router.get('/unread-count', (req, res) => controller.unreadCount(req, res));
router.patch('/read-all', (req, res) => controller.markAllRead(req, res));
router.post('/bulk-delete', (req, res) => controller.dismissMany(req, res));
router.post('/bulk-restore', (req, res) => controller.restoreMany(req, res));
router.patch('/:id/read', (req, res) => controller.markRead(req, res));
router.delete('/:id', (req, res) => controller.dismiss(req, res));
router.post('/:id/restore', (req, res) => controller.restore(req, res));

export default router;
